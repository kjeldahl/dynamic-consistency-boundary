require "bundler/inline"

gemfile true do
  source "https://rubygems.org"
  gem "ruby_event_store", "~> 2.16"
  gem "ostruct"
end

require_relative "dcb_event_store"
require_relative "api"
require_relative "test"

# Demonstrates the difference between unsafe and safe API for decision models

class CourseDefined < RubyEventStore::Event
  def self.tags = ->(event) { "course:#{event.data[:course_id]}" }
end

class StudentSubscribedToCourse < RubyEventStore::Event
  def self.tags =
    ->(event) do
      ["student:#{event.data[:student_id]}", "course:#{event.data[:course_id]}"]
    end
end

def course_capacity_projection(course_id)
  RubyEventStore::Projection
    .from_stream("course:#{course_id}")
    .init(-> { { result: 0 } })
    .when(
      CourseDefined,
      ->(state, event) { state[:result] = event.data.fetch(:capacity) }
    )
end

def number_of_course_subscriptions_projection(course_id)
  RubyEventStore::Projection
    .from_stream("course:#{course_id}")
    .init(-> { { result: 0 } })
    .when(StudentSubscribedToCourse, ->(state, _) { state[:result] += 1 })
end

# Commands
SubscribeStudentToCourse = Data.define(:course_id, :student_id)

# UNSAFE: Using old buildDecisionModel API (has race conditions)
class UnsafeCourseSubscription
  include Api

  def subscribe_student_to_course(course_id:, student_id:)
    # PROBLEM: Between executing these two projections, another thread
    # could add events to "course:c1", making the decision model inconsistent!
    state, stream_conditions =
      buildDecisionModel(
        course_capacity: course_capacity_projection(course_id),
        number_of_subscriptions: number_of_course_subscriptions_projection(course_id)
      )

    # PROBLEM: Between here and store.append, another thread could add events!
    if (state.number_of_subscriptions >= state.course_capacity)
      raise Error, "Course #{course_id} is already fully booked"
    end

    # Lock is only acquired HERE - too late!
    store.append(
      StudentSubscribedToCourse.new(
        data: {
          student_id: student_id,
          course_id: course_id
        }
      ),
      stream_conditions
    )
  end
end

# SAFE: Using new with_decision_model API (no race conditions)
class SafeCourseSubscription
  include Api

  def subscribe_student_to_course(course_id:, student_id:)
    # Locks are acquired BEFORE reading projections and held throughout
    with_decision_model(
      course_capacity: course_capacity_projection(course_id),
      number_of_subscriptions: number_of_course_subscriptions_projection(course_id)
    ) do |state, append|
      # All projections see consistent state (same set of events)
      # Locks are STILL held here, preventing race conditions

      if (state.number_of_subscriptions >= state.course_capacity)
        raise Error, "Course #{course_id} is already fully booked"
      end

      # Append while still holding locks - no race condition!
      append.call(
        StudentSubscribedToCourse.new(
          data: {
            student_id: student_id,
            course_id: course_id
          }
        )
      )
    end
    # Locks released here
  end
end

puts "=== Testing UNSAFE API (has race conditions) ==="

Test
  .new("UNSAFE: Subscribe student to course with capacity")
  .given(CourseDefined.new(data: { course_id: "c1", capacity: 10 }))
  .when(SubscribeStudentToCourse.new(student_id: "s1", course_id: "c1"))
  .expect_event(
    StudentSubscribedToCourse.new(data: { student_id: "s1", course_id: "c1" })
  )
  .run(UnsafeCourseSubscription.new)

puts "\n=== Testing SAFE API (no race conditions) ==="

Test
  .new("SAFE: Subscribe student to course with capacity")
  .given(CourseDefined.new(data: { course_id: "c2", capacity: 10 }))
  .when(SubscribeStudentToCourse.new(student_id: "s2", course_id: "c2"))
  .expect_event(
    StudentSubscribedToCourse.new(data: { student_id: "s2", course_id: "c2" })
  )
  .run(SafeCourseSubscription.new)

puts "\n=== Race Condition Explanation ==="
puts <<~EXPLANATION

  The UNSAFE API has a race condition:

  Thread 1                           Thread 2
  ─────────────────────────────────  ─────────────────────────────
  Execute capacity projection
    → reads stream, sees 5 events
  Execute subscriptions projection
    → reads stream                   Appends new subscription!
    → sees 6 events (INCONSISTENT!)  Stream now has 6 events

  Thread 1's decision model is INCONSISTENT:
  - capacity projection: based on 5 events
  - subscriptions projection: based on 6 events
  - This mixed state NEVER existed!

  The SAFE API prevents this:

  Thread 1                           Thread 2
  ─────────────────────────────────  ─────────────────────────────
  Acquire lock on "course:c1"
  Execute capacity projection
    → reads stream, sees 5 events
  Execute subscriptions projection   Tries to append...
    → reads stream, sees 5 events    BLOCKED (waiting for lock)
  Do business logic
  Append new event
  Release lock                       Lock acquired, proceeds

  Thread 1's decision model is CONSISTENT:
  - Both projections see same 5 events
  - Locks held during entire read-decide-append cycle
EXPLANATION
