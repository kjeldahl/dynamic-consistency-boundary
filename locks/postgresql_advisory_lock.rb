require_relative "lock_interface"
require "zlib"

# PostgreSQL advisory lock implementation
# Provides process-safe locking across multiple application instances
# Requires PostgreSQL database connection
class PostgreSQLAdvisoryLock < LockInterface
  # @param connection_provider [Proc, #call] A proc that returns the database connection
  #   Example: -> { ActiveRecord::Base.connection }
  #   or for RubyEventStore: -> { event_store_client.instance_variable_get(:@repository).client }
  def initialize(connection_provider)
    @connection_provider = connection_provider
  end

  # Acquire PostgreSQL advisory lock for the given key and execute the block
  # The lock is automatically released when the block completes or if an exception occurs
  # @param key [String] Unique identifier for the lock
  # @param timeout [Numeric] Maximum time to wait for lock in seconds (default: 5)
  # @yield Block to execute while holding the lock
  # @return The result of the block
  def with_lock(key, timeout: 5, &block)
    lock_id = hash_key_to_bigint(key)
    connection = @connection_provider.call

    # Try to acquire the lock with timeout
    acquired = try_acquire_lock(connection, lock_id, timeout)

    raise LockTimeoutError, "Could not acquire advisory lock for key '#{key}' (id: #{lock_id}) within #{timeout} seconds" unless acquired

    begin
      block.call
    ensure
      release_lock(connection, lock_id)
    end
  end

  private

  # Convert string key to bigint for PostgreSQL advisory lock
  # Uses CRC32 to create a stable integer from the string
  def hash_key_to_bigint(key)
    # CRC32 gives us a 32-bit integer, which fits in PostgreSQL's bigint
    Zlib.crc32(key)
  end

  # Try to acquire the lock, retrying until timeout
  def try_acquire_lock(connection, lock_id, timeout)
    start_time = Time.now

    loop do
      # Try non-blocking acquire
      result = execute_sql(connection, "SELECT pg_try_advisory_lock($1)", [lock_id])
      return true if result[0]["pg_try_advisory_lock"] == true || result[0]["pg_try_advisory_lock"] == "t"

      # Check timeout
      elapsed = Time.now - start_time
      return false if elapsed >= timeout

      # Small sleep before retry to avoid hammering the database
      sleep 0.05
    end
  end

  def release_lock(connection, lock_id)
    execute_sql(connection, "SELECT pg_advisory_unlock($1)", [lock_id])
  rescue => e
    # Log but don't raise - we're likely in an ensure block
    warn "Failed to release advisory lock #{lock_id}: #{e.message}"
  end

  # Execute SQL with parameters, handling different connection types
  def execute_sql(connection, sql, params)
    # Handle different connection types (ActiveRecord, Sequel, raw PG, etc.)
    if connection.respond_to?(:exec_params)
      # Raw PG::Connection
      connection.exec_params(sql, params)
    elsif connection.respond_to?(:execute)
      # ActiveRecord::ConnectionAdapters::PostgreSQLAdapter
      connection.execute(sanitize_sql(sql, params))
    elsif connection.respond_to?(:fetch)
      # Sequel connection
      connection.fetch(sql, *params).all
    else
      raise LockError, "Unsupported connection type: #{connection.class}"
    end
  end

  # Simple SQL parameter sanitization for ActiveRecord
  def sanitize_sql(sql, params)
    result = sql.dup
    params.each_with_index do |param, index|
      result.sub!("$#{index + 1}", param.to_s)
    end
    result
  end
end
