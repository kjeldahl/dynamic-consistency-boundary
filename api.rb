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

  def buildDecisionModel(**projections)
    # Determine all streams that will be read
    streams = projections.values.flat_map(&:streams).uniq.sort
    event_types = projections.values.flat_map(&:handled_events).uniq

    # Lock streams ONLY during projection execution to ensure consistent reads
    # This fixes Issue #5: all projections see the same event set
    # Locks are released before business logic validation
    store.with_streams_locked(streams) do
      # Execute all projections while holding locks (consistent snapshot)
      model =
        projections.reduce(OpenStruct.new) do |state, (key, projection)|
          state[key] = store.execute(projection).fetch(:result)
          state
        end

      # Capture stream conditions while holding locks
      # This prevents reading from multiple streams simultaneously (Issue #4)
      stream_conditions = {}

      streams.each do |stream_name|
        # Read each stream individually
        query = store.read.stream(stream_name).of_type(event_types)
        last_event = query.last
        stream_conditions[stream_name] = last_event&.event_id if last_event
      end

      # Return model and conditions - locks released here!
      [model, stream_conditions]
    end
    # Locks released - business logic happens without locks
    # Append will acquire locks again for atomic append+link
    # Optimistic concurrency (expected_version) catches conflicts
  end
end
