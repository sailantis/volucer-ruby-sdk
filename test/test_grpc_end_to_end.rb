# frozen_string_literal: true

# End-to-end gRPC: the real server, a real `protoc` message, and the real wire.
#
# The rest of the gRPC suite tests this gem against its own model of a call. This file is the one that
# proves the model is right, because the other end is the Rust server and the bytes are a message
# `protoc` generated.
#
# It is skipped unless a built `volucer` binary is found, the same convention `test_end_to_end.rb`
# uses -- and `VOLUCER_E2E=1` makes a skip a failure in CI.
#
# What each assertion is for:
#
#   * a call reaches this worker and its reply decodes -- the path from content type to handler works;
#   * `grpc-status` is `0` and travels in a *trailer*, not the status line, because the server moves
#     it there -- the one place the worker protocol bends a header into something else;
#   * a method the application does not implement answers UNIMPLEMENTED with the same HTTP 200,
#     which is a normal answer rather than a transport failure;
#   * a status a handler raises arrives with its code and its message, and with no body;
#   * a page request still reaches the HTTP block in the same process, which is the whole reason a
#     call is identified by media type instead of by backend.

require 'minitest/autorun'
require 'socket'
require 'stringio'

require_relative '../lib/volucer'
require_relative 'test_end_to_end'
require_relative 'grpc_fixtures'

if HAVE_PROTOBUF
  class GrpcEndToEndTest < Minitest::Test
    include GrpcTestHelpers

    WORKER = File.join(EndToEnd::SDK_ROOT, 'examples', 'serve_grpc.rb')

    def setup
      case EndToEnd.binary_or_report(has_binary: !EndToEnd.binary.nil?, required: EndToEnd.required?)
      when :fail
        flunk 'VOLUCER_E2E=1 but no volucer binary was found; set VOLUCER_BIN'
      when :skip
        skip 'no volucer binary: set VOLUCER_BIN or build the server checkout'
      end

      @root = Dir.mktmpdir('volucer-ruby-grpc-')
      File.write(File.join(@root, 'app.rb'), "# served by the worker\n")
      @port = EndToEnd.free_port

      command = "#{RbConfig.ruby} #{WORKER.tr('\\', '/')}"
      raise 'the interpreter path contains a single quote' if command.include?("'")

      config = File.join(@root, 'volucer.toml')
      File.write(config, <<~TOML)
        [server]
        default_backend = "grpc"
        http = "127.0.0.1:#{@port}"
        document_root = "#{@root.tr('\\', '/')}"
        front_controller = "app.rb"
        script_extensions = ["rb"]

        [backends.grpc]
        kind = "worker"
        command = '#{command}'
        workers = 1
        max_requests = 0
        grpc_services = ["#{SERVICE}"]
      TOML

      @pid = Process.spawn(EndToEnd.binary, 'serve', '--config', config,
                           out: File.join(@root, 'stdout.log'), err: File.join(@root, 'stderr.log'))
      wait_until_ready
    end

    def teardown
      return if @pid.nil?

      begin
        Process.kill(Gem.win_platform? ? 'KILL' : 'TERM', @pid)
        Process.wait(@pid)
      rescue Errno::ESRCH, Errno::ECHILD, Errno::EINVAL
        nil
      end

      if @root && File.directory?(@root)
        10.times do
          FileUtils.remove_entry(@root)
          break
        rescue Errno::EACCES, Errno::ENOTEMPTY
          sleep 0.05
        end
      end
    end

    def wait_until_ready
      deadline = Time.now + 30
      while Time.now < deadline
        begin
          http_get('/health')
          return
        rescue StandardError
          if Process.waitpid(@pid, Process::WNOHANG)
            logs = File.read(File.join(@root, 'stderr.log'))
            flunk "the server exited before answering:\n#{logs}"
          end
          sleep 0.05
        end
      end

      flunk 'the server never answered within 30s'
    end

    def http_get(path)
      status, = EndToEnd.http_get(@port, path)
      status
    end

    # POST one framed message; return `[http_status, head, trailers, body]`.
    #
    # A raw socket, deliberately: gRPC's outcome travels in the HTTP *trailer section*, and
    # `Net::HTTP` exposes `to_hash` for the head only -- so a test using it would assert the absence
    # of the very thing it is meant to check, and would pass whatever status the worker sent. The two
    # sections are returned separately because "the status is a trailer" is the property worth
    # asserting: a merged lookup would accept a reply that put it in the head.
    def grpc_call(method, message, metadata = {})
      payload = Volucer::Grpc.frame(message.to_proto)
      headers = {
        'content-type' => 'application/grpc+proto',
        'te' => 'trailers',
        'connection' => 'close',
        'content-length' => payload.bytesize.to_s
      }.merge(metadata)

      lines = ["POST /#{SERVICE}/#{method} HTTP/1.1", "Host: 127.0.0.1:#{@port}"]
      lines += headers.map { |name, value| "#{name}: #{value}" }
      lines += ['', '']

      socket = TCPSocket.new('127.0.0.1', @port)
      raw = begin
        socket.write(lines.join("\r\n").b + payload)
        socket.read
      ensure
        socket.close
      end

      parse(raw)
    end

    def parse(raw)
      head, _, rest = raw.partition("\r\n\r\n")
      lines = head.split("\r\n")
      status = lines.first.split[1].to_i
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

        return [payload, body[start..].to_s.split("\r\n").reject(&:empty?)] if size.zero?

        payload << body[start, size]
        position = start + size + 2
      end
    end

    def test_a_call_answers_with_a_decodable_message
      status, _head, trailers, body = grpc_call('SayHello', Greeter::V1::HelloRequest.new(name: 'ada', excitement: 2),
                                                'x-trace-id' => 'abc123', 'x-tenant' => 'acme')

      assert_equal 200, status, 'a gRPC reply is always HTTP 200'
      assert_equal '0', trailers['grpc-status'], trailers.inspect
      refute trailers.key?('grpc-message'), 'a successful call has no reason'

      reply = Greeter::V1::HelloReply.decode(Volucer::Grpc.unframe(body))
      assert_includes reply.message, 'Hello ada!!'
      assert_includes reply.message, 'trace=abc123', 'metadata survives the hop'
      assert_includes reply.message, 'tenant=acme'
      assert_operator reply.served_at_ms, :>, 0
    end

    def test_the_status_arrives_in_the_trailer_section_not_the_head
      _status, head, trailers, = grpc_call('SayHello', Greeter::V1::HelloRequest.new(name: 'ada'))

      refute head.key?('grpc-status'), 'the outcome is not an ordinary header'
      assert trailers.key?('grpc-status'), 'it is a trailer, which is where a client reads it'
      assert_includes head['trailer'].to_s, 'grpc-status',
                      'and the head announces the trailer section it will send'
    end

    def test_an_empty_request_field_gets_the_status_the_handler_raised
      status, _head, trailers, body = grpc_call('SayHello', Greeter::V1::HelloRequest.new(name: ''))

      assert_equal 200, status, 'a failure is still a 200: the outcome is in the trailers'
      assert_equal '3', trailers['grpc-status'], trailers.inspect
      assert_equal 'name must not be empty', trailers['grpc-message']
      assert_equal ''.b, body, 'a failed call carries no message'
    end

    def test_a_refusal_keeps_its_own_status
      status, _head, trailers, = grpc_call('Refuse', Greeter::V1::HelloRequest.new(name: 'bob'))

      assert_equal 200, status
      assert_equal '7', trailers['grpc-status']
      assert_includes trailers['grpc-message'].to_s, 'refuses everyone: bob'
    end

    def test_an_unimplemented_method_is_a_normal_answer
      status, _head, trailers, = grpc_call('NoSuchMethod', Greeter::V1::HelloRequest.new(name: 'ada'))

      assert_equal 200, status
      assert_equal '12', trailers['grpc-status']
      assert_includes trailers['grpc-message'].to_s, 'NoSuchMethod'
    end

    def test_a_page_request_still_reaches_the_worker
      # `grpc` serves a 404 for a page, by name, rather than pretending to have routes.
      assert_equal 404, http_get('/some-page')
    end
  end
else
  class GrpcEndToEndSkippedTest < Minitest::Test
    def test_this_file_needs_protobuf_and_generated_messages
      skip 'google-protobuf or examples/grpc_pb.rb is missing'
    end
  end
end
