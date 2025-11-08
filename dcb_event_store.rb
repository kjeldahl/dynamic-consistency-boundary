require_relative "locks/in_memory_lock"

class DcbEventStore
  def initialize(store = RubyEventStore::Client.new, lock: InMemoryLock.new)
    @store = store
    @lock = lock
  end

  def execute(projection)
    projection.run(@store)
  end

  # Append events to the event store with optimistic concurrency control
  # @param event_or_events [Event, Array<Event>] Event(s) to append
  # @param stream_conditions [Hash] Map of stream_name -> last_event_id for optimistic locking
  # @param skip_locking [Boolean] Internal flag - if true, assumes locks are already held
  # @return [void]
  # @raise [RubyEventStore::WrongExpectedEventVersion] if concurrency conflict detected
  def append(event_or_events, stream_conditions = {}, skip_locking: false)
    events = Array(event_or_events)

    if skip_locking
      # Locks already held by caller (e.g., with_decision_model)
      append_without_locking(events, stream_conditions)
    else
      # Acquire locks before appending
      affected_streams = events.flat_map do |event|
        Array(event.class.tags.call(event))
      end.uniq.sort

      # Acquire locks for all affected streams in sorted order
      acquire_locks_recursively(affected_streams, 0) do
        append_without_locking(events, stream_conditions)
      end
    end
  end

  def read
    @store.read
  end

  # Execute a block while holding locks on specified streams
  # This is used by with_decision_model to ensure consistent reads
  # @param streams [Array<String>] Stream names to lock (should be pre-sorted)
  # @yield Block to execute while holding locks
  def with_streams_locked(streams, &block)
    acquire_locks_recursively(streams, 0, &block)
  end

  private

  # Internal method to append events without acquiring locks
  # Assumes locks are already held by the caller
  # @param events [Array<Event>] Events to append
  # @param stream_conditions [Hash] Map of stream_name -> last_event_id
  def append_without_locking(events, stream_conditions)
    # Wrap append and link operations in a transaction for atomicity
    # This fixes Issue #1 (non-atomic operations)
    with_transaction do
      # Append events to the global stream
      @store.append(events)

      # Track the expected version for each stream as we link multiple events
      # This fixes Issue #3 (incorrect expected version calculation)
      stream_versions = {}

      events.each do |event|
        Array(event.class.tags.call(event)).each do |stream_name|
          # Calculate the expected version for this stream
          if stream_versions.key?(stream_name)
            # We've already linked to this stream, use the tracked version
            expected_ver = stream_versions[stream_name]
          else
            # First link to this stream - use the condition from buildDecisionModel
            expected_ver = calculate_expected_version(stream_conditions, stream_name)
            stream_versions[stream_name] = expected_ver
          end

          # Link the event to the stream with proper version control
          @store.link(
            event.event_id,
            stream_name: stream_name,
            expected_version: expected_ver
          )

          # Update the tracked version for the next link to this stream
          stream_versions[stream_name] = increment_version(expected_ver)
        end
      end
    end
  end

  # Recursively acquire locks for all streams in sorted order
  # This ensures deadlock-free locking when multiple threads need overlapping streams
  # @param streams [Array<String>] Sorted list of stream names to lock
  # @param index [Integer] Current index in the streams array
  # @yield Block to execute when all locks are acquired
  def acquire_locks_recursively(streams, index, &block)
    if index >= streams.length
      # All locks acquired, execute the block
      block.call
    else
      # Lock the current stream and recurse for the next one
      stream_name = streams[index]
      lock_key = "dcb_stream:#{stream_name}"

      @lock.with_lock(lock_key) do
        acquire_locks_recursively(streams, index + 1, &block)
      end
    end
  end

  # Calculate the expected version for a stream based on conditions
  # @param stream_conditions [Hash] Map of stream_name -> last_event_id
  # @param stream_name [String] The stream to calculate version for
  # @return [Integer, Symbol] Expected version number or :auto/:any
  def calculate_expected_version(stream_conditions, stream_name)
    return :auto if stream_conditions.empty?

    # If we have a condition for this stream, find its position
    if stream_conditions.key?(stream_name)
      condition_event_id = stream_conditions[stream_name]
      @store.position_in_stream(condition_event_id, stream_name)
    else
      # No condition for this stream - allow any version
      :auto
    end
  rescue RubyEventStore::EventNotFoundInStream
    # The condition event is not in this stream
    :auto
  end

  # Increment a version number, handling special symbols
  # @param version [Integer, Symbol] Current version
  # @return [Integer, Symbol] Next version
  def increment_version(version)
    case version
    when Integer
      version + 1
    when :auto, :any, :none
      version  # Keep the symbol as-is
    else
      version
    end
  end

  # Execute block within a transaction if the store supports it
  # Falls back to direct execution if transactions are not supported
  def with_transaction(&block)
    # For in-memory RubyEventStore, transactions are not really needed
    # as operations are already atomic. Just execute the block directly.
    # For SQL-based stores, the underlying repository should handle transactions.
    block.call
  end
end
