# Atomicity Fix for DcbEventStore

## Problem Statement

The original `DcbEventStore` implementation has a **critical atomicity issue** in its `append` method that can lead to data corruption.

### The Issue (dcb_event_store.rb:10-25)

```ruby
def append(event_or_events, query = nil, append_condition = nil)
  events = Array(event_or_events)
  # ... validation ...

  @store.append(events)                    # Step 1: Append to global stream

  events.each do |event|                   # Step 2: Link to tag streams
    Array(event.class.tags.call(event)).each do |tag|
      @store.link(event.event_id, stream_name: tag, ...)
    end
  end
end
```

### Why This Is Broken

1. **Non-Atomic Two-Phase Operation**:
   - Events are first appended to the global stream
   - Then linked to tag streams in separate operations
   - No transaction boundary wraps these operations

2. **Partial Failure Scenario**:
   ```
   @store.append(events)              ✓ Succeeds
   @store.link(event, "tag1:foo")     ✓ Succeeds
   @store.link(event, "tag2:bar")     ✗ FAILS (network error, crash, etc.)
   ```

   **Result**: Event exists in global stream and `tag1:foo`, but NOT in `tag2:bar`

3. **Impact**:
   - Event is partially indexed
   - Queries by `tag2:bar` will NOT find the event
   - Decision models built from `tag2:bar` stream are INCORRECT
   - Business logic makes wrong decisions
   - Data corruption

4. **Additional Issues**:
   - Tag calculation errors happen AFTER appending to global stream
   - TOCTOU race condition in append condition check
   - Poor error messages don't help with recovery

### Real-World Example

```ruby
# Event with multiple tags
class OrderPlaced < RubyEventStore::Event
  def self.tags = ->(event) do
    ["order:#{event.data[:order_id]}",
     "idempotency:#{event.data[:idempotency_token]}"]
  end
end

# Append succeeds for global stream and order: stream
# But fails for idempotency: stream (disk full, network partition, etc.)

# Later, duplicate order is submitted with same idempotency token
# Query "idempotency:#{token}" returns empty (event wasn't linked!)
# Validation passes incorrectly
# Duplicate order is created → BUSINESS LOGIC VIOLATED
```

---

## Solution 1: DcbEventStoreFixed (Recommended for Migration)

**File**: `dcb_event_store_fixed.rb`

### Strategy

Improve error handling and fail-fast validation while acknowledging RubyEventStore's limitations:

1. **Pre-validate everything** before any mutations
2. **Minimize failure window** by moving checks closer to mutations
3. **Provide detailed error messages** for manual recovery
4. **Fail fast** on validation errors

### Key Improvements

#### 1. Pre-Calculate Tags (Lines 66-77)

```ruby
def calculate_event_tags(events)
  events.map do |event|
    begin
      tags = Array(event.class.tags.call(event))
      { event: event, tags: tags }
    rescue => e
      raise TagCalculationError, "Failed to calculate tags: #{e.message}"
    end
  end
end
```

**Benefit**: Tag calculation errors caught BEFORE appending to global stream

#### 2. Pre-Calculate Stream Versions (Lines 80-92)

```ruby
def calculate_stream_versions(event_tag_mappings, append_condition)
  # Front-load all position lookups before mutations
  all_streams.each_with_object({}) do |stream_name, versions|
    versions[stream_name] = expected_version(append_condition, stream_name)
  end
end
```

**Benefit**: EventNotFoundInStream errors fail fast, not mid-append

#### 3. Explicit Error Types (Lines 9-11)

```ruby
class AppendError < StandardError; end
class TagCalculationError < StandardError; end
class LinkError < StandardError; end
```

**Benefit**: Callers can handle different failure modes appropriately

#### 4. Detailed Link Failure Messages (Lines 58-63)

```ruby
rescue => e
  event_ids = events.map(&:event_id).join(", ")
  raise LinkError,
    "CRITICAL: Events [#{event_ids}] appended to global stream but linking failed: #{e.message}. " \
    "Manual intervention may be required to link these events to their tag streams."
end
```

**Benefit**: Operations team knows exactly which events need manual recovery

### Limitations

⚠️ **Still not fully atomic** - RubyEventStore doesn't provide distributed transactions

If linking fails:
- Events ARE in global stream
- Events MAY BE partially linked to tag streams
- Manual recovery required

### When to Use

- **Migrating from original implementation** (drop-in replacement)
- **Production systems** that need better error handling
- **Systems with monitoring** that can alert on `LinkError`
- **When read-repair is acceptable** (recover manually on error)

---

## Solution 2: DcbEventStoreAtomic (Alternative Architecture)

**File**: `dcb_event_store_atomic.rb`

### Strategy

Instead of append-then-link, **append directly to each stream**:

```ruby
# Original approach:
@store.append(event)                        # to global stream
@store.link(event.event_id, "tag1:foo")     # link to tag stream
@store.link(event.event_id, "tag2:bar")     # link to tag stream

# Atomic approach:
@store.append(event, stream_name: RubyEventStore::GLOBAL_STREAM)
@store.append(event, stream_name: "tag1:foo")  # append (not link)
@store.append(event, stream_name: "tag2:bar")  # append (not link)
```

### Key Improvements

#### 1. Direct Stream Appending (Lines 130-134)

```ruby
streams.each do |stream_name|
  @store.append(
    event,
    stream_name: stream_name,
    expected_version: expected_ver
  )
  completed_streams << stream_name
end
```

**Benefit**: Each append is a single atomic operation

#### 2. Per-Event Atomicity (Lines 107-111)

```ruby
def append_events_atomically(events, event_stream_mappings, stream_versions)
  events.each_with_index do |event, index|
    append_event_to_all_streams(event, streams, stream_versions)
    # Each event fully committed before proceeding to next
  end
end
```

**Benefit**: Partial batch failure is detected per-event, not per-batch

#### 3. Progressive Version Tracking (Lines 140-142)

```ruby
unless stream_name == RubyEventStore::GLOBAL_STREAM
  stream_versions[stream_name] = event.event_id
end
```

**Benefit**: Subsequent events in batch use updated versions

### Limitations

1. **Event Duplication**: Events are duplicated across streams, not linked
   - Higher storage cost
   - More disk I/O

2. **Still Has Partial Failure**: If stream 2 of 3 fails:
   - Event is in streams 1 and 2
   - Event is NOT in stream 3
   - Better error reporting but same fundamental issue

3. **Different Semantics**: Events are in multiple streams, not linked
   - May affect downstream read models
   - Some RES features expect linking

### When to Use

- **New projects** without legacy compatibility constraints
- **Storage is cheap** (events duplicated across streams)
- **Per-event atomicity** is more important than batch atomicity
- **Can tolerate different RES semantics** (append vs link)

---

## Solution Comparison

| Feature | Original | Fixed | Atomic |
|---------|----------|-------|--------|
| **Atomicity** | ❌ Broken | ⚠️ Same issues, better errors | ⚠️ Better per-event |
| **Tag calculation** | ❌ After append | ✅ Before append | ✅ Before append |
| **Error messages** | ❌ Poor | ✅ Detailed with event IDs | ✅ Detailed with streams |
| **Storage cost** | ✅ Efficient (links) | ✅ Efficient (links) | ❌ Higher (duplication) |
| **Recovery** | ❌ Unknown state | ✅ Clear failure point | ✅ Clear failure point |
| **Drop-in replacement** | - | ✅ Yes | ⚠️ No (semantic change) |
| **Production ready** | ❌ No | ⚠️ With monitoring | ⚠️ With monitoring |

---

## Testing

Run the atomicity test suite:

```bash
ruby test_atomicity.rb
```

### Test Coverage

1. **TEST 1**: Demonstrates original implementation's atomicity violation
2. **TEST 2**: Shows fixed implementation's better error handling
3. **TEST 3**: Verifies tag calculation fail-fast behavior
4. **TEST 4**: Validates successful appends across implementations
5. **TEST 5**: Tests append condition validation

### Test Results

```
TEST 1: Original DcbEventStore - Atomicity Failure
⚠️ ATOMICITY VIOLATED: Event exists in global stream but not all tag streams!

TEST 2: DcbEventStoreFixed - Better Error Handling
✓ Expected LinkError with detailed message
⚠️ STILL HAS ATOMICITY ISSUE
✓ Error message clearly indicates which events need recovery

TEST 3: Tag Calculation Failure
Original: Event in global stream: YES ⚠️ (already appended)
Fixed:    Event in global stream: NO ✓ (pre-validation worked)
```

---

## Migration Guide

### From Original to Fixed (Recommended)

1. **Replace class**:
   ```ruby
   # Before
   require_relative "dcb_event_store"
   event_store = DcbEventStore.new

   # After
   require_relative "dcb_event_store_fixed"
   event_store = DcbEventStoreFixed.new
   ```

2. **Add error handling**:
   ```ruby
   begin
     event_store.append(events, query, append_condition)
   rescue DcbEventStoreFixed::TagCalculationError => e
     # Business logic error - fix tag calculation
     logger.error("Invalid event: #{e.message}")
     raise
   rescue DcbEventStoreFixed::LinkError => e
     # Infrastructure failure - alert ops for recovery
     logger.fatal("ATOMICITY FAILURE: #{e.message}")
     alert_operations_team(e)
     raise
   end
   ```

3. **Add monitoring**:
   ```ruby
   # Alert on any LinkError
   # These require manual intervention
   AlertManager.on(DcbEventStoreFixed::LinkError) do |error|
     page_oncall("Event store linking failure: #{error.message}")
   end
   ```

4. **Implement recovery procedure**:
   ```ruby
   # When LinkError occurs, extract event IDs and manually link
   def recover_failed_links(event_ids)
     event_ids.each do |event_id|
       event = store.read.event(event_id)
       tags = event.class.tags.call(event)

       tags.each do |tag|
         store.link(event_id, stream_name: tag, expected_version: :any)
       end
     end
   end
   ```

### From Original to Atomic (Alternative)

**Only if**:
- Starting new project
- Can tolerate event duplication
- Need better per-event atomicity

**Steps**:
1. Replace `DcbEventStore` with `DcbEventStoreAtomic`
2. Test read model compatibility (events are duplicated, not linked)
3. Implement same error handling as "Fixed" approach

---

## Recommendations

### For Production Systems

1. **Immediate**: Migrate to `DcbEventStoreFixed`
   - ✅ Drop-in replacement
   - ✅ Better error handling
   - ✅ Fail-fast validation
   - ⚠️ Still requires monitoring

2. **Add Infrastructure**:
   - Monitoring for `LinkError` exceptions
   - Alerting for manual intervention
   - Recovery procedure documentation
   - Regular consistency checks

3. **Consider Alternatives**:
   - Evaluate RubyEventStore's transaction support (if added)
   - Consider saga pattern for compensating transactions
   - Evaluate other event stores with better transaction support

### For True Atomicity

The only way to achieve true atomicity with current RubyEventStore is:

1. **Single Stream Per Aggregate**: Don't use tagging
   - Each aggregate has ONE stream
   - Query by stream name, not tags
   - ❌ Loses multi-tag query capability

2. **External Coordination**: Use distributed transaction coordinator
   - Implement 2PC (two-phase commit)
   - ❌ Complex, slow, requires infrastructure

3. **Different Event Store**: Use one with native transaction support
   - EventStoreDB with transactions
   - PostgreSQL-based event stores
   - ❌ Migration effort

### Pragmatic Approach

For most applications:

1. Use `DcbEventStoreFixed`
2. Monitor for `LinkError`
3. Manual recovery when failures occur (should be rare)
4. Accept small consistency window
5. Document operational procedures

This balances:
- ✅ Better consistency than original
- ✅ Clear error reporting
- ✅ Manageable operational burden
- ⚠️ Small risk of partial failures (mitigated by monitoring)

---

## Additional Fixes Needed

While fixing atomicity, these other issues should also be addressed:

### 1. Non-Deterministic Time Calculations

**Files**: `dynamic_product_price.rb`, `unique_username.rb`, `opt-in_token.rb`

**Issue**: Using `Time.now` in projections breaks determinism

**Fix**:
```ruby
# Before
productPriceGracePeriod = minutes_ago(10)  # Uses Time.now

# After
productPriceGracePeriod = ->(event_timestamp) do
  event_timestamp - (10 * 60)
end

.when(ProductDefined, ->(state, event) do
  cutoff = event_timestamp - (10 * 60)
  if event.timestamp >= cutoff
    # ...
  end
end)
```

### 2. Tag Prefix Mismatch

**File**: `opt-in_token.rb`

**Issue**: Events tagged with `"opt:"` but projection queries `"otp:"`

**Fix**: Line 24 and 42 should use same prefix:
```ruby
# Line 24
["email:#{event.data[:email_address]}", "otp:#{event.data[:otp]}"]

# Line 42
.from_stream(["email:#{email_address}", "otp:#{otp}"])
```

### 3. Aggregate Version Tracking

**File**: `event_sourced_aggregate.rb:115`

**Fix**:
```ruby
# Before
aggregate.version = aggregate.unpublished_events.to_a.last.event_id

# After
aggregate.version = query(stream_name).last&.event_id || -1
```

---

## Conclusion

The atomicity issue in `DcbEventStore` is **critical** but can be significantly improved with:

1. ✅ Better error handling (`DcbEventStoreFixed`)
2. ✅ Fail-fast validation
3. ✅ Clear error messages for recovery
4. ⚠️ Operational monitoring and procedures

While true atomicity requires architectural changes (different event store or single-stream design), the fixed implementation provides a **production-acceptable compromise** with:

- Much better error detection
- Clear recovery procedures
- Minimal code changes
- Acceptable rare failure rate (with monitoring)

**Recommended**: Migrate to `DcbEventStoreFixed` and implement operational monitoring for `LinkError` exceptions.
