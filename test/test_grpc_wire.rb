# frozen_string_literal: true

# A gRPC call driven through the real worker loop, over the in-memory channel.
#
# `test_grpc.rb` tests the dispatcher directly, which is where the status mapping lives. This file is
# the other half: it proves the *loop* builds the RESPONSE a client reads, with `grpc-status` in the
# head and the framed body in a BODY frame.
#
# That distinction is not academic. Until this file existed, `on_grpc` was never exercised, and a
# handler returning a `GrpcResponse` raised `ProtocolError` because the normaliser did not know the
# type -- so the README's own example could not have worked. A dispatcher test alone would not have
# caught it, because the bug was in the boundary between the two.

require 'minitest/autorun'

require_relative '../lib/volucer'
require_relative 'test_worker'

require_relative 'grpc_fixtures'

if HAVE_PROTOBUF
  class GrpcWireTest < Minitest::Test
    include GrpcTestHelpers

    # A channel with one gRPC call on it.
    def grpc_channel(method = 'SayHello', body: nil, id: 1)
      Channel.new.hello.request(
        id,
        method: 'POST',
        uri: "/#{SERVICE}/#{method}",
        headers: [['content-type', 'application/grpc+proto']],
        body: body || Volucer::Grpc.frame(hello),
        https: true
      )
    end

    # Run the loop with an HTTP block and, separately, a gRPC one -- they are registered separately
    # because that is the design: a call never falls through to the page handler.
    def served(channel, http: nil, grpc: nil)
      worker = worker_for(channel)
      worker.on_grpc(&grpc) if grpc
      worker.run(&(http || ->(_request, _worker) { Volucer::Response.text("no routes\n", 404) }))
      channel.frames
    end

    def heads(frames)
      frames.select { |header, _| header.message_type == Volucer::MessageType::RESPONSE }.map(&:last)
    end

    def bodies(frames)
      frames.select { |header, _| header.message_type == Volucer::MessageType::BODY }.map(&:last)
    end

    def header_values(head, name)
      head['headers'].select { |key, _| key.downcase == name.downcase }.map(&:last)
    end

    def test_a_call_is_a_200_with_the_status_in_a_header
      dispatcher = dispatcher_for(EchoService.new)
      frames = served(grpc_channel, grpc: ->(request, _worker) { dispatcher.handle(request) })

      response = heads(frames).first
      assert_equal 200, response['status'], 'a gRPC reply is always HTTP 200'
      assert_equal ['0'], header_values(response, 'grpc-status')
      assert_equal ['application/grpc+proto'], header_values(response, 'content-type')
      assert_empty header_values(response, 'grpc-message'), 'no reason, no header'
      assert_includes bodies(frames).join, 'hello:ada'
    end

    def test_a_failure_is_a_200_with_a_status_and_a_message
      dispatcher = dispatcher_for(FailingService.new)
      frames = served(grpc_channel('Refuse'), grpc: ->(request, _worker) { dispatcher.handle(request) })

      response = heads(frames).first
      assert_equal 200, response['status'], 'a gRPC failure is still a 200'
      assert_equal ['7'], header_values(response, 'grpc-status')
      assert_equal ['refused: ada'], header_values(response, 'grpc-message')
      assert_empty bodies(frames), 'a failed call carries no message'
    end

    def test_a_hand_rolled_bytes_reply_is_a_framed_message
      frames = served(grpc_channel, grpc: ->(_request, _worker) { Volucer::Grpc.frame('raw') })

      response = heads(frames).first
      assert_equal ['0'], header_values(response, 'grpc-status')
      assert_equal [Volucer::Grpc.frame('raw')], bodies(frames)
    end

    def test_nil_from_a_hand_rolled_handler_is_an_empty_success_not_an_empty_page
      frames = served(grpc_channel, grpc: ->(_request, _worker) { nil })

      response = heads(frames).first
      assert_equal ['0'], header_values(response, 'grpc-status'), 'nil means success, not an empty page'
      assert_empty bodies(frames)
    end

    def test_a_reply_that_is_not_a_grpc_shape_is_internal
      frames = served(grpc_channel, grpc: ->(_request, _worker) { { 'not' => 'a reply' } })

      response = heads(frames).first
      assert_equal 200, response['status']
      assert_equal ['13'], header_values(response, 'grpc-status')
      assert_equal ['the application failed while serving this call'], header_values(response, 'grpc-message')
    end

    def test_an_unhandled_call_is_unimplemented_not_a_500
      frames = served(grpc_channel, http: ->(_request, _worker) { Volucer::Response.text('a page', 200) })

      assert_equal ['12'], header_values(heads(frames).first, 'grpc-status')
    end

    def test_a_handler_that_raises_answers_internal_on_grpc
      frames = served(grpc_channel, grpc: ->(_request, _worker) { raise 'boom' })

      response = heads(frames).first
      assert_equal 200, response['status'], 'a raised exception must not become an HTTP 500 on a call'
      assert_equal ['13'], header_values(response, 'grpc-status')
      assert_equal ['the application failed while serving this call'], header_values(response, 'grpc-message')
    end

    def test_a_page_request_still_reaches_the_http_handler
      channel = Channel.new.hello.request(1, method: 'GET', uri: '/items', headers: [['accept', 'text/html']])
      frames = served(channel, http: ->(request, _worker) { Volucer::Response.html("<p>#{request.path}</p>") })

      response = heads(frames).first
      assert_equal 200, response['status']
      assert_empty header_values(response, 'grpc-status')
      assert_equal ['<p>/items</p>'], bodies(frames)
    end

    def test_the_two_protocols_are_served_by_one_worker
      dispatcher = dispatcher_for(EchoService.new)
      channel = Channel.new.hello
                       .request(1, method: 'POST', uri: "/#{SERVICE}/SayHello",
                                   headers: [['content-type', 'application/grpc+proto']],
                                   body: Volucer::Grpc.frame(hello))
                       .request(2, method: 'GET', uri: '/page')

      frames = served(channel,
                      http: ->(request, _worker) { Volucer::Response.text("page #{request.path}") },
                      grpc: ->(request, _worker) { dispatcher.handle(request) })

      responses = heads(frames)
      assert_equal 2, responses.size, 'one reply per request, whichever kind it was'
      assert_equal ['0'], header_values(responses[0], 'grpc-status'), 'the call is answered by the dispatcher'
      assert_equal ['text/plain; charset=utf-8'], header_values(responses[1], 'content-type')
      assert_includes bodies(frames).join, 'page /page'
    end
  end
else
  class GrpcWireSkippedTest < Minitest::Test
    def test_this_file_needs_protobuf_and_generated_messages
      skip 'google-protobuf or examples/grpc_pb.rb is missing'
    end
  end
end
