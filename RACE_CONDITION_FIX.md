# Race Condition in Decision Model Building - Analysis & Fix

## The Problem: Non-Repeatable Reads

### Issue #5: Inconsistent Decision Model from Multiple Projections

When building a decision model using multiple projections that read from the same stream(s), there's a **critical race condition** where different projections can see different versions of the same stream.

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

## The Solution: Locked Decision Model Building

### New API: `with_decision_model`

The new API acquires locks on all streams **before** executing projections and holds them **throughout** the entire read-decide-append cycle:

```ruby
def subscribe_student_to_course(course_id:, student_id:)
  with_decision_model(
    course_capacity: course_capacity_projection(course_id),
    number_of_subscriptions: number_of_course_subscriptions_projection(course_id)
  ) do |state, append|
    # 1. Locks acquired BEFORE projections executed
    # 2. All projections see consistent snapshot
    # 3. Locks STILL held during business logic
    # 4. Locks STILL held during append

    if (state.number_of_subscriptions >= state.course_capacity)
      raise Error, "Course is fully booked"
    end

    append.call(
      StudentSubscribedToCourse.new(
        data: { student_id: student_id, course_id: course_id }
      )
    )
  end
  # 5. Locks released after block completes
end
```

### How It Works

1. **Pre-Lock Acquisition**: Identify all streams used by projections
2. **Sorted Locking**: Acquire locks in sorted order (prevents deadlocks)
3. **Consistent Read**: Execute all projections while holding locks
4. **Protected Decision**: Business logic validation happens while holding locks
5. **Atomic Append**: Event appending happens while holding locks
6. **Single Release**: All locks released together after completion

### Timeline with Safe API

```
Thread 1                                    Thread 2
────────────────────────────────────────────────────────
with_decision_model starts
├─ Identifies streams: ["course:c1"]
└─ Acquires lock on "course:c1" ✓

Execute Projection A
  ├─ Reads "course:c1"
  └─ Sees events: [E1, E2, E3]

Execute Projection B                       Attempts to append to "course:c1"
  ├─ Reads "course:c1"                     └─ BLOCKED (waiting for lock)
  └─ Sees events: [E1, E2, E3]                  ↓
                                                 ↓
Validate business rules (3 < 10 ✓)              ↓
                                                 ↓
Append E4 to "course:c1" ✓                      ↓
                                                 ↓
Release lock on "course:c1"                     ↓
                                           Lock acquired ✓
                                           Proceeds with consistent read
```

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

The lock scope spans the entire command execution:

```
┌─────────────────────────────────────────────────┐
│ with_decision_model                             │
│   ┌───────────────────────────────────────────┐ │
│   │ LOCKS HELD                                │ │
│   │                                           │ │
│   │ 1. Execute Projection A                  │ │
│   │ 2. Execute Projection B                  │ │
│   │ 3. Execute Projection C                  │ │
│   │ 4. Build decision model                  │ │
│   │ 5. Validate business rules               │ │
│   │ 6. Append event(s)                       │ │
│   │                                           │ │
│   └───────────────────────────────────────────┘ │
│ (locks released)                                │
└─────────────────────────────────────────────────┘
```

## Migration Guide

### Old (Unsafe) API

```ruby
def my_command(id:)
  state, stream_conditions = buildDecisionModel(
    projection_a: projection_a(id),
    projection_b: projection_b(id)
  )

  # Business logic
  validate(state)

  # Append
  store.append(create_event(state), stream_conditions)
end
```

### New (Safe) API

```ruby
def my_command(id:)
  with_decision_model(
    projection_a: projection_a(id),
    projection_b: projection_b(id)
  ) do |state, append|
    # Business logic (locks held)
    validate(state)

    # Append (locks still held)
    append.call(create_event(state))
  end
end
```

### When to Use Which API

**Use `with_decision_model` (SAFE) when:**
- ✅ Multiple projections read from the same stream(s)
- ✅ Strong consistency is required
- ✅ Business invariants must be strictly enforced
- ✅ Concurrent modifications are expected

**Use `buildDecisionModel` (LEGACY) when:**
- ⚠️ Single projection on a single stream
- ⚠️ No overlapping streams across projections
- ⚠️ Very low concurrency
- ⚠️ Eventual consistency is acceptable

**Recommendation**: Always use `with_decision_model` unless you have a specific reason not to.

## Performance Considerations

### Lock Duration

Locks are held for the duration of:
1. Reading all projection streams
2. Executing projection logic
3. Business rule validation
4. Event appending

**Mitigation**:
- Keep projection logic fast (pure functions)
- Minimize business logic complexity
- Use indexed reads where possible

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

See `safe_api_example.rb` for examples demonstrating:
- ✅ Unsafe API with race condition
- ✅ Safe API without race condition
- ✅ Timeline diagrams of execution

Run tests:
```bash
ruby safe_api_example.rb
ruby all.rb  # All existing tests pass with both APIs
```

## Summary

| Aspect | Old API (`buildDecisionModel`) | New API (`with_decision_model`) |
|--------|-------------------------------|--------------------------------|
| **Consistency** | ❌ Non-repeatable reads | ✅ Consistent snapshot |
| **Race Conditions** | ❌ Yes - different projections see different states | ✅ No - all projections see same state |
| **Lock Timing** | ⚠️ Only during append | ✅ During entire read-decide-append |
| **Invariant Safety** | ❌ Can violate invariants | ✅ Guarantees invariants |
| **Deadlock Prevention** | ✅ Sorted locks | ✅ Sorted locks |
| **Concurrency** | ⚠️ Higher but unsafe | ✅ Lower but safe |
| **Use Case** | Legacy / eventual consistency | Strict consistency required |
