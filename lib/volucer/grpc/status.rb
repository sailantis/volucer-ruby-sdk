# frozen_string_literal: true

# The gRPC status codes, and the exception that carries one out of a handler.
#
# A gRPC outcome is not an HTTP status: it travels in the trailer section, after the body, because a
# streaming reply has to be able to send headers before its outcome exists. So a handler says what
# happened by naming a status, and the server moves it to where a client reads it.
#
# The numbers are gRPC's, and they are constants rather than a class hierarchy because they are wire
# values: a handler passes one to `GrpcResponse` and a client compares it against the number it
# received.

module Volucer
  module Grpc
    OK = 0
    CANCELLED = 1
    UNKNOWN = 2
    INVALID_ARGUMENT = 3
    DEADLINE_EXCEEDED = 4
    NOT_FOUND = 5
    ALREADY_EXISTS = 6
    PERMISSION_DENIED = 7
    RESOURCE_EXHAUSTED = 8
    FAILED_PRECONDITION = 9
    ABORTED = 10
    OUT_OF_RANGE = 11
    UNIMPLEMENTED = 12
    INTERNAL = 13
    UNAVAILABLE = 14
    DATA_LOSS = 15
    UNAUTHENTICATED = 16

    NAMES = {
      OK => 'OK', CANCELLED => 'CANCELLED', UNKNOWN => 'UNKNOWN',
      INVALID_ARGUMENT => 'INVALID_ARGUMENT', DEADLINE_EXCEEDED => 'DEADLINE_EXCEEDED',
      NOT_FOUND => 'NOT_FOUND', ALREADY_EXISTS => 'ALREADY_EXISTS',
      PERMISSION_DENIED => 'PERMISSION_DENIED',
      RESOURCE_EXHAUSTED => 'RESOURCE_EXHAUSTED',
      FAILED_PRECONDITION => 'FAILED_PRECONDITION', ABORTED => 'ABORTED',
      OUT_OF_RANGE => 'OUT_OF_RANGE', UNIMPLEMENTED => 'UNIMPLEMENTED',
      INTERNAL => 'INTERNAL', UNAVAILABLE => 'UNAVAILABLE', DATA_LOSS => 'DATA_LOSS',
      UNAUTHENTICATED => 'UNAUTHENTICATED'
    }.freeze

    # Raise from a gRPC method to choose the status code the client receives.
    #
    # The whole point of the exception is the status code: Volucer carries the outcome out of the
    # application as a `grpc-status` header and moves it into the response trailers, so an exception
    # is how a handler says "this call failed, and here is the code the client should see". Any other
    # exception is reported as INTERNAL, because a failure the application could not describe is
    # exactly what that code means.
    #
    #   class GreeterService
    #     def say_hello(_ctx, request)
    #       raise Volucer::Grpc::GrpcStatusException.invalid_argument('name required') if request.name.empty?
    #
    #       Greeter::V1::HelloReply.new(message: "Hello #{request.name}")
    #     end
    #   end
    class GrpcStatusException < StandardError
      attr_reader :status

      def initialize(message = '', status: INTERNAL)
        super(message)
        @status = status
      end

      def status_name
        NAMES.fetch(@status, '')
      end

      class << self
        def cancelled(message = 'Cancelled')
          new(message, status: CANCELLED)
        end

        def unknown(message = 'Unknown')
          new(message, status: UNKNOWN)
        end

        def invalid_argument(message = 'Invalid Argument')
          new(message, status: INVALID_ARGUMENT)
        end

        def deadline_exceeded(message = 'Deadline Exceeded')
          new(message, status: DEADLINE_EXCEEDED)
        end

        def not_found(message = 'Not Found')
          new(message, status: NOT_FOUND)
        end

        def already_exists(message = 'Already Exists')
          new(message, status: ALREADY_EXISTS)
        end

        def permission_denied(message = 'Permission Denied')
          new(message, status: PERMISSION_DENIED)
        end

        def resource_exhausted(message = 'Resource Exhausted')
          new(message, status: RESOURCE_EXHAUSTED)
        end

        def failed_precondition(message = 'Failed Precondition')
          new(message, status: FAILED_PRECONDITION)
        end

        def aborted(message = 'Aborted')
          new(message, status: ABORTED)
        end

        def out_of_range(message = 'Out of Range')
          new(message, status: OUT_OF_RANGE)
        end

        def unimplemented(message = 'Unimplemented')
          new(message, status: UNIMPLEMENTED)
        end

        def internal(message = 'Internal')
          new(message, status: INTERNAL)
        end

        def unavailable(message = 'Unavailable')
          new(message, status: UNAVAILABLE)
        end

        def data_loss(message = 'Data Loss')
          new(message, status: DATA_LOSS)
        end

        def unauthenticated(message = 'Unauthenticated')
          new(message, status: UNAUTHENTICATED)
        end
      end
    end
  end
end
