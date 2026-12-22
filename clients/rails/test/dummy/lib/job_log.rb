# frozen_string_literal: true

# What the dummy app's jobs did.
module JobLog
  @mutex = Mutex.new
  @entries = []
  @released = false

  class << self
    def record(job, args, **extra)
      @mutex.synchronize { @entries << { job: job, args: args, **extra } }
    end

    def entries
      @mutex.synchronize { @entries.dup }
    end

    def clear!
      @mutex.synchronize do
        @entries = []
        @released = false
      end
    end

    def release!
      @released = true
    end

    def released?
      @released
    end
  end
end
