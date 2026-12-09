# frozen_string_literal: true

require_relative 'status'

# gRPC's message framing: one compression-flag byte, a big-endian `u32` length, then that many bytes.
#
# Volucer deliberately does not parse gRPC. It routes a call by path, hands the worker the framed body
# the client sent, and relays the framed body the worker returns. So the framing has to be undone
# somewhere before a message can be decoded, and redone before a reply can be sent -- and doing it
# here is what lets a handler take and return plain message objects.
#
# Every method served this way is unary. Volucer's reply path buffers one message and does not carry a
# server-streaming body, so a request frame that declares more than one message is refused rather
# than silently answered with the first.
module Volucer
  module Grpc
    # One flag byte and a `u32` length.
    HEADER_LEN = 5

    FLAG_COMPRESSED = 0x01

    module_function

    # Unframe one request message.
    #
    # @raise [GrpcStatusException] when the body is not exactly one uncompressed message.
    def unframe(body)
      bytes = body.to_s.b

      if bytes.bytesize < HEADER_LEN
        # An empty body is not an error: a method with no request fields is still sent as a
        # five-byte frame, but a client that sent nothing at all means "the default message",
        # which decodes to an empty one.
        return ''.b if bytes.empty?

        raise GrpcStatusException.invalid_argument(
          "a gRPC request must be a framed message: #{bytes.bytesize} bytes is fewer than the " \
          "#{HEADER_LEN}-byte frame header"
        )
      end

      if (bytes.getbyte(0) & FLAG_COMPRESSED) != 0
        # The server forwards the bytes untouched, so decompressing them here would mean the adapter
        # owning an encoding negotiation the application never took part in.
        raise GrpcStatusException.unimplemented(
          'this service received a compressed gRPC message, which it cannot decode'
        )
      end

      declared = bytes.byteslice(1, 4).unpack1('N')
      message = bytes.byteslice(HEADER_LEN..) || ''.b

      if message.bytesize != declared
        raise GrpcStatusException.invalid_argument(
          "a gRPC request frame declares #{declared} message bytes but carries #{message.bytesize}"
        )
      end

      message
    end

    # Frame one reply message for the client.
    #
    # The compression flag is always zero: the adapter never compresses, and the server relays the
    # bytes as given.
    def frame(message)
      payload = message.to_s.b
      "\x00".b + [payload.bytesize].pack('N') + payload
    end
  end
end
