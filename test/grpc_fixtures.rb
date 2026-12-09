# frozen_string_literal: true

# Fixtures shared by the two gRPC test files.
#
# A file of its own because `rake test` loads every `test_*.rb` into **one** process: a second file
# that redefined `EchoService` or reassigned `HAVE_PROTOBUF` would warn, and re-running the first
# file's tests from inside the second is not what a shared fixture should mean.
#
# Everything here needs `google-protobuf` and the `protoc` output in `examples/`, because the dispatcher
# takes its schema from the descriptor. `HAVE_PROTOBUF` is what each file branches on, so the suite
# still runs for someone who has neither -- the gem is stdlib-only, and this is the exception.

begin
  require 'google/protobuf'
  require_relative '../examples/grpc_pb'
  HAVE_PROTOBUF = true
rescue LoadError
  HAVE_PROTOBUF = false
end

if HAVE_PROTOBUF
  # A handler with one RPC per schema method. Named after the `.proto`, in snake_case.
  class EchoService
    def say_hello(ctx, request)
      @seen = ctx
      Greeter::V1::HelloReply.new(message: "hello:#{request.name}")
    end

    attr_reader :seen

    # Not an RPC: the descriptor has no method by this name, so it is ignored rather than refused.
    def helper
      :not_an_rpc
    end

    # In the schema but deliberately not implemented, to prove a subset is allowed.
    def self.name = 'GreeterService'
  end

  # Implements only half of the schema.
  class PartialService
    def say_hello(_ctx, request)
      Greeter::V1::HelloReply.new(message: "partial:#{request.name}")
    end
  end

  # Implements a name the schema does not declare.
  class OffSchemaService
    def not_in_the_proto(_ctx, _request)
      Greeter::V1::HelloReply.new(message: 'nope')
    end
  end

  # Raises the two kinds of failure a handler can.
  class FailingService
    def say_hello(_ctx, request)
      raise Volucer::Grpc::GrpcStatusException.invalid_argument('name must not be empty') if request.name.empty?

      raise 'a connection string: postgres://user:secret@db'
    end

    def refuse(_ctx, request)
      raise Volucer::Grpc::GrpcStatusException.permission_denied("refused: #{request.name}")
    end
  end

  module GrpcTestHelpers
    SERVICE = 'greeter.v1.Greeter'

    def dispatcher_for(handler, service = SERVICE, report: nil)
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new }, report: report)
      dispatcher.service(service, handler)
      dispatcher
    end

    def call_request(method, body: ''.b, headers: [], uri: nil)
      Volucer::Request.new(
        method: 'POST',
        uri: uri || "/#{SERVICE}/#{method}",
        headers: [['content-type', 'application/grpc+proto']] + headers,
        body: body,
        remote_addr: '192.0.2.10',
        https: true
      )
    end

    def hello(name = 'ada')
      Greeter::V1::HelloRequest.new(name: name).to_proto
    end

    def decode(reply)
      Greeter::V1::HelloReply.decode(Volucer::Grpc.unframe(reply.payload))
    end
  end
end
