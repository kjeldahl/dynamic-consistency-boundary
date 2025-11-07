require_relative "lock_interface"
require "monitor"

# In-memory lock implementation using Ruby Mutex
# WARNING: Only works within a single process - not suitable for distributed systems
# Use for testing or single-process applications only
class InMemoryLock < LockInterface
  def initialize
    @locks = {}
    @locks_monitor = Monitor.new
  end

  # Acquire lock for the given key and execute the block
  # Uses a mutex per key to ensure thread-safety within the process
  # @param key [String] Unique identifier for the lock
  # @param timeout [Numeric] Maximum time to wait for lock in seconds (default: 5)
  # @yield Block to execute while holding the lock
  # @return The result of the block
  def with_lock(key, timeout: 5, &block)
    mutex = get_or_create_mutex(key)

    # Try to acquire the lock with timeout
    acquired = mutex.try_lock
    unless acquired
      # If we can't get it immediately, wait with timeout
      start_time = Time.now
      until acquired || (Time.now - start_time) > timeout
        sleep 0.01  # Small sleep to avoid busy waiting
        acquired = mutex.try_lock
      end

      raise LockTimeoutError, "Could not acquire lock for key '#{key}' within #{timeout} seconds" unless acquired
    end

    begin
      block.call
    ensure
      mutex.unlock if mutex.owned?
    end
  end

  private

  def get_or_create_mutex(key)
    @locks_monitor.synchronize do
      @locks[key] ||= Mutex.new
    end
  end
end
