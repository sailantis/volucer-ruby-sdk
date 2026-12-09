# frozen_string_literal: true

require_relative 'dispatcher'

# Loads an application's gRPC service registrations from `grpc_services.rb`.
#
# Registering services is the one piece of a gRPC worker that has nothing to do with a framework. A
# dispatcher already carries the resolver that builds handlers, so reading a file and applying what it
# returns needs no container at all.
#
# The file sits in the project root and **evaluates to** a callable receiving the dispatcher:
#
#   # grpc_services.rb
#   require_relative 'app/greeter_service'
#
#   ->(rpc) { rpc.service('greeter.v1.Greeter', GreeterService) }
#
# A **file rather than configuration**, because a handler is a class and configuration is often read
# before the application has finished loading; a class behind a lazy autoload would not be defined at
# that point. The file is loaded when the worker starts, which is late enough, and it can return a
# lambda that captures whatever the application built.
module Volucer
  module Grpc
    # The file an application puts its registrations in, relative to the project root.
    FILE = 'grpc_services.rb'

    module_function

    # Apply the project's registrations to a dispatcher.
    #
    # A project with no file gets its dispatcher back unchanged: every call is then `UNIMPLEMENTED`,
    # which is the truthful answer for an application that has no gRPC services, and it means a worker
    # serving both protocols does not need the file to exist.
    #
    # A file that does not evaluate to a callable is refused rather than ignored. That is a deploy-time
    # mistake, and a worker that started anyway would answer `UNIMPLEMENTED` to every client with
    # nothing to say why.
    #
    # @param project_root [String] absolute path to the application root.
    # @raise [RuntimeError] when the file exists but does not evaluate to a callable.
    def load(dispatcher, project_root)
      path = File.join(File.expand_path(project_root), FILE)
      return dispatcher unless File.file?(path)

      registrations = evaluate(path)

      unless registrations.respond_to?(:call)
        raise RuntimeError, "#{FILE} must evaluate to a callable."
      end

      registrations.call(dispatcher)

      dispatcher
    end

    # The value the file evaluates to.
    #
    # `Kernel.load` is the usual way to read a file of definitions, but it returns `true` and discards
    # the file's value -- so it cannot be used by a caller that wants one. `eval` with the path as its
    # filename is the direct equivalent of PHP's `require`, which does return the value, and it keeps
    # the file's own path in a backtrace.
    def evaluate(path)
      TOPLEVEL_BINDING.eval(File.read(path, encoding: 'UTF-8'), path, 1)
    end
  end
end
