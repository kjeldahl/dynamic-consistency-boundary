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
