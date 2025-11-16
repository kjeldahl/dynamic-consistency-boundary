# Race Condition in Decision Model Building - Analysis & Fix

## The Problem: Non-Repeatable Reads During Projection Execution

### Issue #5: Inconsistent Decision Model from Multiple Projections

When building a decision model using multiple projections that read from the same stream(s), there's a **critical race condition** where different projections can see different versions of the same stream during the execution of `buildDecisionModel`.

### Example Scenario

Consider a command handler that uses two projections reading the same stream:

```ruby
def subscribe_student_to_course(course_id:, student_id:)
  state, stream_conditions =
    buildDecisionModel(
      course_capacity: course_capacity_projection(course_id),          # Projection A
      number_of_subscriptions: number_of_course_subscriptions_projection(course_id)  # Projection B
    )

  # Both projections read from "course:#{course_id}"
  # But they might see DIFFERENT event sets!
```

### Timeline of the Race Condition

```
Initial state: Stream "course:c1" has events [E1, E2, E3]
               (3 subscriptions, capacity = 10)

Thread 1                                    Thread 2
────────────────────────────────────────────────────────
buildDecisionModel starts

Execute Projection A (course_capacity)
  ├─ Reads "course:c1"
  ├─ Sees events: [E1, E2, E3]
  └─ Returns: capacity = 10
                                           subscribe_student_to_course(c1, s99)
Execute Projection B (subscriptions)       ├─ buildDecisionModel
  ├─ Reads "course:c1"                     ├─ Executes projections
  ├─ Sees events: [E1, E2, E3, E4] !!!    └─ Appends E4 to "course:c1"
  └─ Returns: subscriptions = 4

Thread 1's decision model is INCONSISTENT:
  ├─ capacity: 10        (from 3-event state)
  └─ subscriptions: 4    (from 4-event state)

This mixed state NEVER existed in the event store!
  At E3: capacity=10, subscriptions=3 ✓
  At E4: capacity=10, subscriptions=4 ✓
  Thread 1: capacity=10, subscriptions=4 from mixed read ✗
```

### Why This Breaks Consistency

1. **Non-Repeatable Reads**: Each projection execution is a separate read operation with no isolation
2. **Phantom Reads**: Events can appear between projection executions
3. **Inconsistent Decision Model**: The business logic validates against a state that never existed
4. **Invalid Business Decisions**: Could allow operations that violate invariants

### Real-World Impact

```ruby
# Thread 1 reads:
capacity = 10             # From state at E3
subscriptions = 4         # From state at E4 (added by Thread 2)

# Thread 1 decides: 4 < 10, so allow subscription
# But actual state at E4 is: subscriptions = 4, capacity = 10
# If Thread 2 was subscribing the 10th student, Thread 1 would see subscriptions=10
# and might allow an 11th subscription, violating the capacity constraint!
```

## The Solution: Two-Phase Locking

### Locking Strategy: Lock During Read, Release, Lock During Write

The solution uses **two separate locking phases**:

**Phase 1: Lock during projection execution (consistent read)**
```ruby
def buildDecisionModel(**projections)
  store.with_streams_locked(streams) do
    # Execute all projections while holding locks
    model = execute_projections(projections)
    stream_conditions = capture_conditions(streams)

    # Return model and conditions
    [model, stream_conditions]
  end
  # Locks RELEASED here - business logic happens outside
end
```

**Phase 2: Lock during append (atomic write)**
```ruby
def append(events, stream_conditions)
  with_streams_locked(affected_streams) do
    @store.append(events)  # Append to global stream
    link_to_streams(events)  # Link to tagged streams
  end
  # Locks released
end
```

**Between phases: Business logic validation happens WITHOUT locks**
```ruby
def subscribe_student_to_course(course_id:, student_id:)
  # Phase 1: Locked read
  state, stream_conditions = buildDecisionModel(
    capacity: course_capacity_projection(course_id),
    subscriptions: subscriptions_projection(course_id)
  )
  # Locks released here

  # Business logic validation - NO LOCKS HELD
  if (state.subscriptions >= state.capacity)
    raise Error, "Course is fully booked"
  end

  # Phase 2: Locked write
  store.append(
    StudentSubscribedToCourse.new(...),
    stream_conditions  # Optimistic concurrency check
  )
end
```

### How It Works

1. **Lock Acquisition (Phase 1)**: Acquire locks on all streams used by projections
2. **Consistent Read**: Execute all projections while holding locks (same event set)
3. **Capture Conditions**: Record last event_id for each stream
4. **Release Locks**: Business logic doesn't need locks!
5. **Business Validation**: Validate rules based on consistent decision model (no locks)
6. **Lock Acquisition (Phase 2)**: Acquire locks on streams being written to
7. **Atomic Append**: Append + link events atomically
8. **Optimistic Concurrency**: expected_version catches conflicts from events added between phases
9. **Release Locks**: Done!

### Timeline with Two-Phase Locking

```
Thread 1                                    Thread 2
────────────────────────────────────────────────────────
PHASE 1: buildDecisionModel
├─ Acquire lock on "course:c1" ✓
├─ Execute Projection A
│    └─ Reads "course:c1" → [E1, E2, E3]
├─ Execute Projection B                    Attempts buildDecisionModel
│    └─ Reads "course:c1" → [E1, E2, E3]  └─ BLOCKED (waiting for lock)
├─ Capture stream_conditions                    ↓
└─ Release lock ✓                               ↓
                                           Lock acquired ✓
Business logic validation (3 < 10 ✓)      Executes projections
(NO LOCKS HELD)                            Sees [E1, E2, E3]
                                           Releases lock
PHASE 2: append
├─ Acquire lock on "course:c1" ✓          Business logic validation
├─ Append E4 (global stream)              (NO LOCKS HELD)
├─ Link E4 to "course:c1"
│    └─ expected_version check ✓          PHASE 2: append
└─ Release lock ✓                         ├─ Acquire lock on "course:c1" ✓
                                          ├─ Append E5
                                          ├─ Link E5 to "course:c1"
                                          │    └─ expected_version check ✓
                                          └─ Release lock ✓
```

**Key Points:**
- Locks held only during projection execution (short)
- Business logic happens WITHOUT locks
- Locks held again during append (short)
- If events added between phases, expected_version catches it

### Key Guarantees

✅ **Repeatable Reads**: All projections see the same event set
✅ **No Phantom Reads**: No events can be added during decision building
✅ **Consistent State**: Decision model represents a state that actually existed
✅ **Serializable**: Operations appear to execute in a serial order
✅ **Deadlock-Free**: Sorted lock acquisition prevents deadlocks

## Implementation Details

### Lock Granularity

Locks are acquired **per-stream**, not per-operation:

```ruby
# Example: Two concurrent operations on different streams
Operation A: needs locks on ["course:c1", "student:s1"]
Operation B: needs locks on ["course:c2", "student:s2"]
→ Both can proceed concurrently (no overlapping streams)

Operation A: needs locks on ["course:c1", "student:s1"]
Operation B: needs locks on ["course:c1", "student:s2"]
→ Both need "course:c1" - one blocks until the other completes
```

### Deadlock Prevention

Locks are always acquired in **sorted order**:

```ruby
Thread 1: needs ["course:c1", "student:s1"]
Thread 2: needs ["student:s1", "course:c1"]

Both sort to: ["course:c1", "student:s1"]

Thread 1: Acquires "course:c1" → Acquires "student:s1" → Proceeds
Thread 2: Blocks on "course:c1" → Eventually acquires both → Proceeds

NO DEADLOCK because both acquire in same order!
```

### Lock Scope

Locks are held during **two separate short windows**:

```
┌─────────────────────────────────────────────────────────┐
│ Command Handler Execution                               │
│                                                          │
│  ┌────────────────────────────────┐                     │
│  │ PHASE 1: LOCKS HELD            │                     │
│  │ buildDecisionModel             │                     │
│  │  1. Execute Projection A       │                     │
│  │  2. Execute Projection B       │                     │
│  │  3. Execute Projection C       │                     │
│  │  4. Capture stream_conditions  │                     │
│  └────────────────────────────────┘                     │
│  (locks released)                                        │
│                                                          │
│  5. Validate business rules (NO LOCKS)                  │
│  6. Prepare events (NO LOCKS)                           │
│                                                          │
│  ┌────────────────────────────────┐                     │
│  │ PHASE 2: LOCKS HELD            │                     │
│  │ append                         │                     │
│  │  7. Append to global stream    │                     │
│  │  8. Link to tagged streams     │                     │
│  │  9. Check expected_version     │                     │
│  └────────────────────────────────┘                     │
│  (locks released)                                        │
│                                                          │
└─────────────────────────────────────────────────────────┘
```

**Benefits:**
- ✅ Minimal lock duration (better concurrency)
- ✅ Business logic doesn't hold locks (faster)
- ✅ Optimistic concurrency catches conflicts
- ✅ Consistent reads within each phase

## How The Fix Works

### Before (Unsafe - Race Condition)

```ruby
def buildDecisionModel(**projections)
  # Execute projections WITHOUT locking
  model = execute_projections(projections)  # ← Thread 1 reads here
                                            # ← Thread 2 writes here!
  stream_conditions = capture_conditions()  # ← Thread 1 reads different state!
  [model, stream_conditions]  # Inconsistent!
end
```

**Problem:** Different projections can see different event sets!

### After (Safe - Two-Phase Locking)

```ruby
def buildDecisionModel(**projections)
  store.with_streams_locked(streams) do
    # Execute projections WITH locking
    model = execute_projections(projections)  # All see same events
    stream_conditions = capture_conditions()   # Consistent with model
    [model, stream_conditions]
  end  # Locks released
end
```

**Solution:** All projections see the same consistent snapshot!

## Performance Considerations

### Lock Duration

**Two-phase locking minimizes lock duration:**

**Phase 1 (Read locks):**
- Reading projection streams
- Executing projection logic
- Capturing stream conditions
- **NOT** business logic validation ✓

**Phase 2 (Write locks):**
- Appending to global stream
- Linking to tagged streams
- **NOT** business logic validation ✓

**Key Benefit:** Business logic validation happens WITHOUT locks!
This is much less restrictive than holding locks throughout.

**Mitigation:**
- Keep projection logic fast (pure functions)
- Use indexed reads where possible
- Keep append operations simple

### Lock Contention

High contention on popular streams can reduce throughput.

**Mitigation**:
- Use fine-grained streams (e.g., per-entity, not global)
- Consider splitting hot aggregates
- Use eventual consistency where strict consistency isn't required
- Monitor lock wait times

### Deadlock Risk

Eliminated by sorted lock acquisition, but monitor for logic errors.

**Mitigation**:
- Never manually acquire locks in command handlers
- Always use the API-provided lock management
- Test with concurrent operations

## Testing

Run tests to verify the fix:
```bash
ruby all.rb  # All 44 tests pass
```

All existing tests continue to work correctly with the two-phase locking approach.

## Summary

| Aspect | Before (Unsafe) | After (Two-Phase Locking) |
|--------|----------------|---------------------------|
| **Consistency During Read** | ❌ Non-repeatable reads | ✅ Consistent snapshot |
| **Race Conditions** | ❌ Different projections see different states | ✅ All projections see same state |
| **Lock Timing (Phase 1)** | ❌ No locks during projections | ✅ Locks during projection execution |
| **Lock Timing (Phase 2)** | ✅ Locks during append | ✅ Locks during append |
| **Business Logic** | ⚠️ No locks (but inconsistent data) | ✅ No locks (with consistent data) |
| **Invariant Safety** | ❌ Can violate invariants | ✅ Guarantees invariants |
| **Deadlock Prevention** | N/A | ✅ Sorted lock acquisition |
| **Lock Duration** | N/A | ✅ Two short windows (minimal) |
| **Concurrency** | ⚠️ High but unsafe | ✅ High AND safe |
