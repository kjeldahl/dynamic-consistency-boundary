require "bundler/inline"

gemfile true do
  source "https://rubygems.org"
  gem "ruby_event_store", "~> 2.16"
  gem "ostruct"
end

require_relative "dcb_event_store"
require_relative "dcb_event_store_fixed"
require_relative "dcb_event_store_atomic"

# Test event that can simulate tag calculation failures
class TestEvent < RubyEventStore::Event
  def self.tags
    ->(event) do
      # Simulate tag calculation error if flag is set
      if event.data[:fail_tag_calculation]
        raise "Tag calculation failed!"
      end

      ["tag1:#{event.data[:id]}", "tag2:#{event.data[:category]}"]
    end
  end
end

# Test event with simple tags
class SimpleEvent < RubyEventStore::Event
  def self.tags = ->(event) { "simple:#{event.data[:id]}" }
end

# Mock store that can simulate link failures
class FailingStore < RubyEventStore::Client
  attr_accessor :fail_on_link_count, :link_call_count

  def initialize
    super
    @fail_on_link_count = nil
    @link_call_count = 0
  end

  def link(event_id, stream_name:, expected_version: nil)
    @link_call_count += 1
    if @fail_on_link_count && @link_call_count >= @fail_on_link_count
      raise StandardError, "Simulated link failure"
    end
    super
  end
end

def print_test_header(title)
  puts "\n" + "=" * 80
  puts title
  puts "=" * 80
end

def print_section(title)
  puts "\n#{title}"
  puts "-" * 80
end

def check_event_in_streams(store, event_id, expected_streams)
  results = {}
  expected_streams.each do |stream_name|
    found = store.read.stream(stream_name).to_a.any? { |e| e.event_id == event_id }
    results[stream_name] = found
  end
  results
end

# =============================================================================
# TEST 1: Demonstrate the atomicity problem with original implementation
# =============================================================================
print_test_header("TEST 1: Original DcbEventStore - Atomicity Failure")

print_section("Setup: Create store that fails on 2nd link operation")
failing_store = FailingStore.new
failing_store.fail_on_link_count = 2
dcb_store = DcbEventStore.new(failing_store)

print_section("Action: Try to append event with 2 tags (will fail on 2nd link)")
event = TestEvent.new(data: { id: "123", category: "test" })
expected_streams = [RubyEventStore::GLOBAL_STREAM, "tag1:123", "tag2:test"]

begin
  dcb_store.append(event)
  puts "❌ UNEXPECTED: Append succeeded (should have failed)"
rescue => e
  puts "✓ Expected failure: #{e.message}"
end

print_section("Result: Check which streams contain the event")
results = check_event_in_streams(failing_store, event.event_id, expected_streams)
results.each do |stream, found|
  status = found ? "✓ PRESENT" : "✗ MISSING"
  puts "  #{stream}: #{status}"
end

if results[RubyEventStore::GLOBAL_STREAM] && !results["tag2:test"]
  puts "\n⚠️  ATOMICITY VIOLATED: Event exists in global stream but not all tag streams!"
  puts "    This is data corruption - event is not queryable by all its tags."
else
  puts "\n✓ Atomicity preserved (or implementation handles it differently)"
end

# =============================================================================
# TEST 2: Demonstrate fix with DcbEventStoreFixed
# =============================================================================
print_test_header("TEST 2: DcbEventStoreFixed - Better Error Handling")

print_section("Setup: Create store that fails on 2nd link operation")
failing_store2 = FailingStore.new
failing_store2.fail_on_link_count = 2
dcb_store_fixed = DcbEventStoreFixed.new(failing_store2)

print_section("Action: Try to append event with 2 tags")
event2 = TestEvent.new(data: { id: "456", category: "test" })
expected_streams2 = [RubyEventStore::GLOBAL_STREAM, "tag1:456", "tag2:test"]

begin
  dcb_store_fixed.append(event2)
  puts "❌ UNEXPECTED: Append succeeded (should have failed)"
rescue DcbEventStoreFixed::LinkError => e
  puts "✓ Expected LinkError with detailed message:"
  puts "  #{e.message[0..150]}..."
rescue => e
  puts "✓ Caught error: #{e.class} - #{e.message[0..100]}"
end

print_section("Result: Check which streams contain the event")
results2 = check_event_in_streams(failing_store2, event2.event_id, expected_streams2)
results2.each do |stream, found|
  status = found ? "✓ PRESENT" : "✗ MISSING"
  puts "  #{stream}: #{status}"
end

if results2[RubyEventStore::GLOBAL_STREAM] && !results2["tag2:test"]
  puts "\n⚠️  STILL HAS ATOMICITY ISSUE: Event in global stream but not all tags"
  puts "    However, error message now clearly indicates which events need recovery"
else
  puts "\n✓ Improved error handling"
end

# =============================================================================
# TEST 3: Test tag calculation failure (fail fast)
# =============================================================================
print_test_header("TEST 3: Tag Calculation Failure - Fail Fast")

print_section("Original implementation")
store1 = RubyEventStore::Client.new
dcb_store1 = DcbEventStore.new(store1)
bad_event = TestEvent.new(data: { id: "789", category: "test", fail_tag_calculation: true })

begin
  dcb_store1.append(bad_event)
  puts "❌ Should have failed"
rescue => e
  puts "Caught: #{e.class} - #{e.message}"
  in_global = store1.read.stream(RubyEventStore::GLOBAL_STREAM).to_a.any? { |ev| ev.event_id == bad_event.event_id }
  puts "Event in global stream: #{in_global ? 'YES ⚠️ (already appended)' : 'NO ✓ (failed before append)'}"
end

print_section("Fixed implementation - fails BEFORE any mutations")
store2 = RubyEventStore::Client.new
dcb_store2 = DcbEventStoreFixed.new(store2)
bad_event2 = TestEvent.new(data: { id: "790", category: "test", fail_tag_calculation: true })

begin
  dcb_store2.append(bad_event2)
  puts "❌ Should have failed"
rescue DcbEventStoreFixed::TagCalculationError => e
  puts "✓ Caught TagCalculationError (as expected)"
  puts "  #{e.message}"
  in_global = store2.read.stream(RubyEventStore::GLOBAL_STREAM).to_a.any? { |ev| ev.event_id == bad_event2.event_id }
  puts "Event in global stream: #{in_global ? 'YES ⚠️' : 'NO ✓ (pre-validation worked)'}"
end

# =============================================================================
# TEST 4: Successful append with all implementations
# =============================================================================
print_test_header("TEST 4: Successful Append - All Implementations")

implementations = [
  { name: "Original DcbEventStore", store: DcbEventStore.new },
  { name: "Fixed DcbEventStoreFixed", store: DcbEventStoreFixed.new },
  { name: "Atomic DcbEventStoreAtomic", store: DcbEventStoreAtomic.new }
]

implementations.each do |impl|
  print_section(impl[:name])
  event = SimpleEvent.new(data: { id: "test_#{impl[:name]}" })
  expected_streams = [RubyEventStore::GLOBAL_STREAM, "simple:test_#{impl[:name]}"]

  begin
    impl[:store].append(event)
    puts "✓ Append succeeded"

    # Check all streams
    results = check_event_in_streams(impl[:store].instance_variable_get(:@store), event.event_id, expected_streams)
    all_present = results.values.all?

    if all_present
      puts "✓ Event present in all expected streams"
    else
      puts "✗ Event missing from some streams:"
      results.each { |s, found| puts "  #{s}: #{found ? '✓' : '✗'}" }
    end
  rescue => e
    puts "✗ Unexpected error: #{e.class} - #{e.message}"
  end
end

# =============================================================================
# TEST 5: Concurrent append condition violation
# =============================================================================
print_test_header("TEST 5: Append Condition Validation")

print_section("Setup: Create initial event")
store = RubyEventStore::Client.new
dcb_fixed = DcbEventStoreFixed.new(store)

initial_event = SimpleEvent.new(data: { id: "initial" })
dcb_fixed.append(initial_event)

print_section("Action: Try to append with wrong append condition")
query = store.read.stream("simple:new")
new_event = SimpleEvent.new(data: { id: "new" })

begin
  # Simulate concurrent modification: append_condition is stale
  fake_condition = "non-existent-event-id"
  dcb_fixed.append(new_event, query, fake_condition)
  puts "✗ Should have failed with WrongExpectedEventVersion"
rescue RubyEventStore::WrongExpectedEventVersion => e
  puts "✓ Correctly rejected stale append condition"
  puts "  #{e.message}"
end

print_test_header("SUMMARY")
puts <<~SUMMARY

  Key Findings:

  1. ORIGINAL IMPLEMENTATION (dcb_event_store.rb):
     - ✗ Not atomic: If linking fails, events exist in global stream but not tag streams
     - ✗ Tag calculation errors happen AFTER append
     - ✗ Poor error messages for partial failures

  2. FIXED IMPLEMENTATION (dcb_event_store_fixed.rb):
     - ✓ Pre-validates tag calculation before mutations
     - ✓ Provides detailed error messages with event IDs for recovery
     - ✓ Fail-fast on validation errors
     - ⚠️  Still not fully atomic due to RubyEventStore limitations
     - ✓ Documents critical failures for manual intervention

  3. ATOMIC IMPLEMENTATION (dcb_event_store_atomic.rb):
     - ✓ Appends to each stream directly (no linking)
     - ✓ Each event fully committed before proceeding to next
     - ✓ Better atomicity guarantees per event
     - ⚠️  Higher storage cost (events duplicated, not linked)
     - ⚠️  Still has partial failure possibility within multi-stream append

  RECOMMENDATION:
  - Use DcbEventStoreFixed for better error handling and recovery
  - For true atomicity, RubyEventStore would need distributed transaction support
  - Consider implementing a saga pattern for compensating transactions
  - Add monitoring/alerting for LinkError exceptions to detect partial failures
SUMMARY
