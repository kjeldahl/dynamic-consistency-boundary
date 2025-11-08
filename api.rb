module Api
  Error = Class.new(StandardError)

  def initialize(event_store: DcbEventStore.new)
    @store = event_store
  end
  attr_reader :store

  def call(command)
    method_name =
      command.class.to_s.gsub(/([a-z\d])([A-Z])/, '\1_\2').downcase.to_sym
    execution = method(method_name)
    execution.call(**command.to_h)
  end

  # Execute a command handler block with locked access to decision model
  # This ensures consistent reads across all projections and prevents
  # race conditions between reading and appending
  #
  # @param projections [Hash] Map of projection_name => projection
  # @yield [model, append_fn] Yields decision model and append function
  # @return Result of the block
  def with_decision_model(**projections, &block)
    # Determine all streams that will be read
    streams = projections.values.flat_map(&:streams).uniq.sort

    # Acquire locks on all streams BEFORE reading projections
    # This prevents race conditions where different projections see different versions
    store.with_streams_locked(streams) do
      # Build decision model while holding locks
      model =
        projections.reduce(OpenStruct.new) do |state, (key, projection)|
          state[key] = store.execute(projection).fetch(:result)
          state
        end

      # Capture stream conditions while holding locks
      stream_conditions = {}
      event_types = projections.values.flat_map(&:handled_events).uniq

      streams.each do |stream_name|
        query = store.read.stream(stream_name).of_type(event_types)
        last_event = query.last
        stream_conditions[stream_name] = last_event&.event_id if last_event
      end

      # Create an append function that uses the captured stream_conditions
      # Still holding locks at this point, so skip re-locking in append
      append_fn = ->(event_or_events) do
        store.append(event_or_events, stream_conditions, skip_locking: true)
      end

      # Yield to command handler with model and append function
      # Locks are STILL held during business logic validation
      block.call(model, append_fn)
    end
    # Locks released after block completes
  end

  # Legacy method for backwards compatibility
  # WARNING: This has race conditions! Use with_decision_model instead
  def buildDecisionModel(**projections)
    # Execute all projections to build the decision model
    model =
      projections.reduce(OpenStruct.new) do |state, (key, projection)|
        state[key] = store.execute(projection).fetch(:result)
        state
      end

    # Read each stream individually and capture its last event_id
    # This prevents reading from multiple streams simultaneously (Issue #4)
    stream_conditions = {}
    streams = projections.values.flat_map(&:streams).uniq
    event_types = projections.values.flat_map(&:handled_events).uniq

    streams.each do |stream_name|
      # Read each stream individually
      query = store.read.stream(stream_name).of_type(event_types)
      last_event = query.last
      stream_conditions[stream_name] = last_event&.event_id if last_event
    end

    [model, stream_conditions]
  end
end
