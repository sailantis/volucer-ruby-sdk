# A gRPC service in Ruby, dispatched from the descriptor `protoc` already generated.
#
# **Why this is not annotation-driven, like the PHP and Python SDKs.** Ruby's `Method#parameters`
# returns `[[:req, :name]]` and no types at all, and `Method#return_type` does not exist -- so there is
# no way to read "this parameter is a HelloRequest" off a method. The other option, reading the AST,
# raises on Ruby 4: `RubyVM::AbstractSyntaxTree.of` refuses an ISEQ Prism compiled.
#
# So the wire schema comes from where Ruby keeps it: the `ServiceDescriptor` the generated
# `grpc_pb.rb` registers in the global pool. `pool.lookup("greeter.v1.Greeter")` knows every method,
# and each `MethodDescriptor` knows its `input_type` and `output_type` message class. The application
# never restates the schema, and it never writes a stub -- which is also why nothing here competes
# with `protoc`: `--ruby_out` emits messages only, and there is no `--grpc-ruby_out`.
#
# What is left for the application is one ordinary class with one ordinary method per RPC, named
# after the RPC in snake_case. Everything about framing, parsing and status codes is the SDK's.
#
#     protoc --ruby_out=examples examples/grpc.proto
#     ruby examples/serve_grpc.rb

require 'google/protobuf'
require_relative 'grpc_pb'

require_relative '../lib/volucer'

module Greeter
  module V1
    # One RPC. The first parameter is the call's context and the second its request message; the
    # return value is the reply message. Nothing is declared twice: the dispatcher already knows the
    # types from the descriptor, so this method only has to be named after `SayHello`.
    class GreeterService
      def say_hello(ctx, request)
        # Raising is how a handler chooses the status a client reads. Any other exception becomes
        # INTERNAL, is reported, and its message is withheld -- an exception message is as likely to
        # hold a connection string as an explanation.
        raise Volucer::Grpc::GrpcStatusException.invalid_argument('name must not be empty') if request.name.empty?

        # Metadata is the client's own headers, minus the HTTP envelope. A real service would use it
        # for a trace id or a tenant; here it is echoed back so the hop is visible.
        trace = ctx.metadata_value('x-trace-id') || 'none'
        tenant = ctx.metadata_value('x-tenant') || 'none'
        bangs = '!' * [1, request.excitement].max

        Greeter::V1::HelloReply.new(
          message: "Hello #{request.name}#{bangs} (trace=#{trace} tenant=#{tenant} peer=#{ctx.peer_address})",
          served_at_ms: (Time.now.to_f * 1000).to_i
        )
      end

      # A second RPC, answering with a status instead of a message. Kept separate from `say_hello`
      # because the two are different outcomes on the wire: this one has `grpc-status: 7` in the
      # trailers and no body, and it is worth seeing that a failed call still arrives as HTTP 200.
      #
      # It is declared in the `.proto` as well. The dispatcher builds its method table from the
      # descriptor, so a method the schema does not declare is one no handler can register -- which
      # is the one real cost of taking the schema from the descriptor rather than from annotations.
      def refuse(_ctx, request)
        raise Volucer::Grpc::GrpcStatusException.permission_denied(
          "this example refuses everyone: #{request.name}"
        )
      end
    end
  end
end

# The dispatcher's two seams, the same pair the PHP and Python SDKs take:
#
#   resolver -- builds a handler instance from a class, so a framework integration can pass its
#               container and get injection exactly like a controller.
#   report   -- where an unexpected failure goes. A client reads only a status code, so without this
#               a failure would leave no trace anywhere.
dispatcher = Volucer::Grpc::ServiceDispatcher.new(
  resolver: ->(handler_class) { handler_class.new },
  report: ->(message, error) { warn "[grpc] #{message} (#{error.class})" }
)

# Registered by name, with the descriptor supplying the method table. The handler class is looked up
# by convention from the service name, or passed explicitly -- here explicitly, because the example
# is one file.
dispatcher.service('greeter.v1.Greeter', Greeter::V1::GreeterService)

# `on_grpc` registers the handler and `run` starts the loop, which is the shape a worker needs when it
# also serves pages. `grpc` is the same thing for a worker that serves only calls.
worker = Volucer::Worker.connect
worker.on_grpc { |request, _worker| dispatcher.handle(request) }

worker.run do |request, _worker|
  Volucer::Response.text("this worker serves gRPC calls; no HTTP route for #{request.uri}\n", 404)
end

# The backend configuration, so this file is self-contained. Save it and point the server at it:
#
#     [server]
#     http = "0.0.0.0:8001"
#
#     [backends.grpc]
#     kind = "worker"
#     command = "ruby /absolute/path/to/examples/serve_grpc.rb"
#     workers = 2
#     grpc_services = ["greeter.v1.Greeter"]
#
# Then call it. `examples/grpc_client.rb` speaks the protocol directly, so a reply is visible without
# installing a gRPC client.
