# frozen_string_literal: true

require_relative 'status'
require_relative 'framer'
require_relative 'context'

# Registry of gRPC services, and the bridge from a Volucer call to a handler method.
#
# Volucer identifies a call by its path -- `/pkg.Service/Method` -- and hands the worker the framed
# message the client sent. A gRPC service is a fixed contract, so registration is per **service**,
# and this class does the three things a handler should not have to:
#
#   * resolve the handler through the application's own container or factory, so a service is written
#     with injection exactly like a controller;
#   * unframe the request, decode it into the message class the schema names, and frame the reply;
#   * turn a thrown exception into the status code a client reads.
#
# ## Where the schema comes from
#
# **The descriptor, not the method signature.** Ruby cannot answer "what class is this parameter".
# `Method#parameters` returns names and no types, `Method#return_type` does not exist, and reading the
# AST raises on Ruby 4 -- `RubyVM::AbstractSyntaxTree.of` refuses an ISEQ Prism compiled.
#
# That is not a limitation here, because `protoc --ruby_out` emits **messages only**: there is no
# `--grpc-ruby_out`, no generated service class, and no client stub, so there is nothing to conform to
# and nothing to conflict with. The one place Ruby keeps the service contract is the
# `ServiceDescriptor` the generated file registers in the global pool, and it has everything needed:
#
#   pool.lookup('greeter.v1.Greeter')
#     SayHello : greeter.v1.HelloRequest -> greeter.v1.HelloReply
#
# So registration names the service, and the schema supplies the rest. The `.proto` stays the single
# source of truth, and a method the schema does not declare -- or a misspelling -- is caught at
# registration rather than at the first call it receives.
#
# A method is matched to its RPC by name in **snake_case**: `SayHello` is `say_hello`, which is what a
# Ruby reader would write anyway.
module Volucer
  module Grpc
    class ServiceDispatcher
      # A service whose handler was registered, with its method table.
      Registration = Struct.new(:handler, :methods, keyword_init: true)

      # @param resolver [#call] Build a handler instance from a class. A framework integration passes
      #   its container here, so a handler is injected exactly like a controller.
      # @param report [#call, nil] Where an unexpected failure goes, with `(message, exception)`. A gRPC
      #   client reads only a status code, so without this a failure would leave no trace anywhere.
      def initialize(resolver:, report: nil)
        @resolver = resolver
        @report = report
        @services = {}
      end

      # Register a service handler for one gRPC service name.
      #
      # The handler may be an instance, or a class to resolve through the resolver given at
      # construction. The methods are discovered from the service descriptor, so a handler missing one
      # of them is reported here rather than on the first call it receives.
      #
      # @param service [String] the gRPC service name, e.g. `greeter.v1.Greeter`.
      # @param handler [Object, Class] a handler instance, or a class to resolve.
      def service(service, handler)
        descriptor = descriptor_for(service)
        instance = resolve(handler)
        methods = methods_of(descriptor, instance, service)

        if methods.empty?
          raise ArgumentError,
                "gRPC service handler #{instance.class} implements none of the #{descriptor.count} " \
                "method(s) #{service} declares: #{descriptor.map { |m| ruby_name(m.name) }.join(', ')}"
        end

        @services[service] = Registration.new(handler: instance, methods: methods)
        self
      end

      # The registered service names.
      def services
        @services.keys
      end

      # Whether a service name is registered.
      def has?(service)
        @services.key?(service)
      end

      # Answer one call, returning the reply Volucer should send.
      #
      # This never raises: a client reads the outcome from the trailers, so every failure becomes a
      # `GrpcResponse` with a status rather than an exception that would abandon the call.
      def handle(request)
        pair = request.grpc_method

        if pair.nil?
          # A gRPC content type on a path that is not `/service/method`. The server only routes
          # well-formed paths here, so this is a client that built the path wrong.
          return GrpcResponse.fail(INVALID_ARGUMENT, 'a gRPC call path must be /pkg.Service/Method')
        end

        service, called = pair
        registration = @services[service]

        if registration.nil?
          registered = @services.empty? ? 'none' : @services.keys.join(', ')

          return GrpcResponse.fail(
            UNIMPLEMENTED,
            "this application registered no gRPC service #{service}; registered: #{registered}"
          )
        end

        slot = registration.methods[called]

        if slot.nil?
          implemented = registration.methods.keys.join(', ')

          return GrpcResponse.fail(
            UNIMPLEMENTED,
            "method #{called} is not implemented on gRPC service #{service}; implemented: #{implemented}"
          )
        end

        invoke(registration.handler, service, called, slot, request)
      end

      private

      def invoke(handler, service, called, slot, request)
        body = Grpc.unframe(request.body)
        message = parse_or_refuse(body, slot[:input], service, called)
        reply = handler.public_send(slot[:ruby_name], Context.from_request(request), message)

        unless reply.is_a?(slot[:output])
          raise GrpcStatusException.internal(
            "#{slot[:ruby_name]} must return #{slot[:output]}, but returned #{reply.class}"
          )
        end

        GrpcResponse.message(Grpc.frame(reply.to_proto))
      rescue GrpcStatusException => e
        GrpcResponse.fail(e.status, e.message)
      rescue StandardError => e
        # A failure the application could not describe. The detail goes to the reporter; the client is
        # told only that the call failed, because an exception message is as likely to hold a
        # connection string as an explanation.
        report("gRPC #{service}/#{called} failed: #{e.message}", e)

        GrpcResponse.fail(INTERNAL, 'the application failed while serving this call')
      end

      def report(message, exception)
        if @report.nil?
          warn(message)
          return
        end

        @report.call(message, exception)
      rescue StandardError
        # `handle` must never raise, so a reporter that throws -- or a closed stderr -- cannot be
        # allowed to become the failure it was meant to describe.
        nil
      end

      # Decode a request message, answering INVALID_ARGUMENT when the bytes are not one.
      #
      # A body that is framed correctly but is not that message is the client's fault, not the
      # application's -- the same rule `Grpc.unframe` already applies to the framing itself. Without
      # this the `ParseError` would reach the catch-all and be reported as INTERNAL, which would both
      # tell the client the wrong thing and log every junk body as an application failure.
      def parse_or_refuse(body, message_class, service, called)
        message_class.decode(body)
      rescue StandardError => e
        raise GrpcStatusException.invalid_argument(
          "the request could not be parsed as #{message_class.name} for #{service}/#{called}: #{e.message}"
        )
      end

      # The service descriptor for a name, from the pool the generated file filled.
      def descriptor_for(service)
        require 'google/protobuf'

        descriptor = ::Google::Protobuf::DescriptorPool.generated_pool.lookup(service)

        unless descriptor.is_a?(::Google::Protobuf::ServiceDescriptor)
          raise ArgumentError,
                "#{service} is not a gRPC service the loaded descriptors know; register the file " \
                'protoc generated for it first'
        end

        descriptor
      rescue LoadError
        raise ArgumentError,
              'gRPC service registration needs the google-protobuf gem: a dispatcher reads its schema ' \
              'from the descriptor the generated file registers'
      end

      # Collect a handler's RPC methods, keyed by the name a call path uses.
      #
      # A method the schema declares but the handler does not implement is left out, so a service may
      # implement a subset -- the rest answer `UNIMPLEMENTED` by name. A method the handler has that
      # the schema does not declare is not an RPC and is ignored.
      def methods_of(descriptor, handler, service)
        table = {}
        own = own_methods(handler)

        descriptor.each do |method|
          ruby = ruby_name(method.name)
          next unless own.include?(ruby)

          table[method.name] = {
            ruby_name: ruby,
            input: message_class(method.input_type, service, method.name),
            output: message_class(method.output_type, service, method.name)
          }
        end

        table
      end

      # The names of the methods a handler defines itself.
      #
      # **`respond_to?` is not enough**, and the difference is a real bug: it is true for every
      # `Object` and `Kernel` method, so a schema method whose snake_case name collides -- `Send`,
      # `Hash`, `Display`, `Method` -- would be registered even though the handler never wrote it, and
      # the call would fail inside `invoke` as an apparent application error. A method counts as
      # implemented only when its owner is not one of those two, which is what makes "a method the
      # handler does not implement answers UNIMPLEMENTED" true.
      def own_methods(handler)
        handler.public_methods(false).map(&:to_s) | inherited_beyond_object(handler)
      end

      # A handler's public methods that come from a class of its own rather than from `Object`.
      #
      # `public_methods(false)` misses a service defined by a mixin, which is an ordinary way to share
      # RPCs, so the inherited set is filtered instead of ignored -- by owner, not by name, because
      # only the owner says where the method came from.
      def inherited_beyond_object(handler)
        handler.public_methods.select do |name|
          owner = handler.method(name).owner
          ![Object, Kernel, BasicObject].include?(owner) && handler.respond_to?(name)
        rescue NameError
          false
        end.map(&:to_s)
      end

      def message_class(type, service, called)
        require 'google/protobuf'

        ::Google::Protobuf::DescriptorPool.generated_pool.lookup(type.name).msgclass
      rescue StandardError => e
        raise ArgumentError,
              "#{service}/#{called} names message #{type.name}, which no generated file has loaded: #{e.message}"
      end

      # `SayHello` -> `say_hello`, `GetHTTPStatus` -> `get_http_status`.
      def ruby_name(method_name)
        method_name.to_s
                   .gsub(/([A-Z]+)([A-Z][a-z])/, '\1_\2')
                   .gsub(/([a-z\d])([A-Z])/, '\1_\2')
                   .tr('-', '_')
                   .downcase
      end

      def resolve(handler)
        return handler unless handler.is_a?(Class)

        instance = @resolver.call(handler)

        unless instance.is_a?(handler)
          raise ArgumentError,
                "the handler resolver returned #{instance.class} for #{handler}; it must return an instance of it"
        end

        instance
      end
    end
  end
end
