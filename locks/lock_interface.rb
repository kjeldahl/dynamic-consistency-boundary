# Abstract interface for polymorphic locking mechanism
# Implementations must provide thread-safe or process-safe locking
class LockInterface
  # Acquire lock for the given key and execute the block
  # @param key [String] Unique identifier for the lock
  # @yield Block to execute while holding the lock
  # @return The result of the block
  # @raise LockError if lock cannot be acquired or times out
  def with_lock(key, &block)
    raise NotImplementedError, "#{self.class} must implement #with_lock"
  end
end

class LockError < StandardError; end
class LockTimeoutError < LockError; end
