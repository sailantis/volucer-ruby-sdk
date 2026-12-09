# Call the example service, without a gRPC client library.
#
# A gRPC call is an HTTP/1.1 POST with a framed body, so nothing here needs `grpc`: this writes the
# frame, posts it, and reads the outcome out of the trailers where gRPC puts it.
#
#     ruby examples/serve_grpc.rb      # in one terminal
#     ruby examples/grpc_client.rb     # in another, after starting the server
#     ruby examples/grpc_client.rb --bad      # a call that fails on purpose
#
# Three things worth noticing, because they are what people get wrong:
#
#   * the HTTP status is 200 whatever happened -- the outcome is `grpc-status`, in the trailer
#     section, so a client that checks the status line is checking a constant;
#   * a failed call has no body -- on success the frame is present and carries the message, on
#     failure `grpc-message` carries the sentence instead, and that is not a message a parser can read;
#   * `Net::HTTP` cannot read the outcome. It exposes `to_hash` for the head only, so
#     `response['grpc-status']` is nil for a reply that carries it -- which looks exactly like a
#     server that sent no status. This uses a raw socket for that reason alone.

require 'socket'

require 'google/protobuf'
require_relative 'grpc_pb'

require_relative '../lib/volucer'

SERVICE = 'greeter.v1.Greeter'

def call(host, port, method, message, metadata = {})
  body = Volucer::Grpc.frame(message.to_proto)

  headers = {
    'content-type' => 'application/grpc+proto',
    'te' => 'trailers',
    'connection' => 'close',
    'content-length' => body.bytesize.to_s
  }.merge(metadata)

  request = ["POST /#{SERVICE}/#{method} HTTP/1.1", "Host: #{host}:#{port}"]
  request += headers.map { |name, value| "#{name}: #{value}" }
  request += ['', '']

  socket = TCPSocket.new(host, port)
  begin
    socket.write(request.join("\r\n").b + body.b)
    raw = socket.read
  ensure
    socket.close
  end

  parse(raw)
end

# Split a raw HTTP/1.1 response into status, head, trailers and decoded body. The two header
# sections are returned separately rather than merged, because "the status is a trailer" is the
# property worth asserting -- a merged lookup would accept a reply that put it in the head.
def parse(raw)
  head, _, rest = raw.partition("\r\n\r\n")
  lines = head.split("\r\n")
  status = lines.first.split(' ')[1].to_i
  received = pairs(lines.drop(1))

  trailers = {}
  payload =
    if received['transfer-encoding'].to_s.downcase == 'chunked'
      body, trailer_lines = dechunk(rest)
      trailers = pairs(trailer_lines)
      body
    else
      rest
    end

  [status, received, trailers, payload]
end

def pairs(lines)
  lines.each_with_object({}) do |line, found|
    name, separator, value = line.partition(':')
    next if separator.empty?

    found[name.strip.downcase] = value.strip
  end
end

def dechunk(body)
  payload = +''.b
  position = 0

  loop do
    end_of_size = body.index("\r\n", position)
    return [payload, []] if end_of_size.nil?

    size = body[position...end_of_size].split(';').first.to_i(16)
    start = end_of_size + 2

    if size.zero?
      return [payload, body[start..].to_s.split("\r\n").reject(&:empty?)]
    end

    payload << body[start, size]
    position = start + size + 2
  end
end

host = '127.0.0.1'
port = 8001
method = 'SayHello'
name = 'ada'

ARGV.each do |argument|
  case argument
  when '--bad' then method = 'Refuse'
  when '--missing' then method = 'Missing'
  when /\A--port=(\d+)\z/ then port = Regexp.last_match(1).to_i
  when /\A--name=(.+)\z/ then name = Regexp.last_match(1)
  end
end

request = Greeter::V1::HelloRequest.new(name: name, excitement: 2)
status, _head, trailers, payload = call(host, port, method, request,
                                        'x-trace-id' => 'abc123', 'x-tenant' => 'acme')

grpc_status = trailers['grpc-status']
if grpc_status.nil?
  puts "the reply carried no grpc-status, which is not success: HTTP #{status}"
  puts "  head     #{_head.inspect}"
  puts "  trailers #{trailers.inspect}"
  exit 1
end

if grpc_status != '0'
  puts "#{method}: grpc-status #{grpc_status} -- #{trailers['grpc-message']}"
  exit 0
end

reply = Greeter::V1::HelloReply.decode(Volucer::Grpc.unframe(payload))

puts "#{method}: grpc-status 0"
puts "  message      #{reply.message}"
puts "  served_at_ms #{reply.served_at_ms}"
