# frozen_string_literal: true

# What a gRPC handler is told about the call it is serving.
#
# Volucer hands the worker the whole request -- headers, cookies, peer address, scheme -- because a
# gRPC call arrives as an ordinary HTTP request whose body happens to be framed protobuf. There is no
# separate metadata representation to translate: `#metadata` is the request's headers, minus the ones
# that describe the HTTP body rather than the call.
#
# Handlers may also stash values on it with `#with_value`, which is how a middleware-style wrapper can
# carry something forward to the method it wraps.
module Volucer
  module Grpc
    # Headers that describe the HTTP envelope, not the call. A gRPC client's metadata is everything
    # else it sent.
    ENVELOPE_HEADERS = %w[
      content-type content-length te connection transfer-encoding host user-agent
    ].freeze

    class Context
      def initialize(request, values = {})
        @request = request
        @values = values
      end

      def self.from_request(request)
        new(request)
      end

      # The call's metadata: every header the client sent except the HTTP envelope.
      def metadata
        @request.headers.each_with_object({}) do |(name, value), found|
          lowered = name.to_s.downcase
          next if ENVELOPE_HEADERS.include?(lowered)

          found[lowered] = value
        end
      end

      # One metadata value by name, case-insensitively, or nil.
      def metadata_value(name)
        metadata[name.to_s.downcase]
      end

      # The address the call came from.
      def peer_address
        @request.remote_addr.to_s
      end

      # Whether the call arrived over TLS.
      def secure?
        @request.https?
      end

      # The service and method, as `[service, method]`, or nil if the path is not a call path.
      def method_pair
        @request.grpc_method
      end

      # The cookies the client sent.
      #
      # A worker has no CGI environment, so an application that reads a session off a gRPC call needs
      # this rather than a superglobal.
      def cookies
        @request.cookies
      end

      # A value carried forward by a wrapper, or nil.
      def get_value(key, default = nil)
        @values.fetch(key, default)
      end

      # All carried values.
      attr_reader :values

      # A copy of this context with one more value on it.
      def with_value(key, value)
        Context.new(@request, @values.merge(key => value))
      end
    end
  end
end
