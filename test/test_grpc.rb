# frozen_string_literal: true

# The gRPC dispatcher: framing, descriptor binding and status mapping.
#
# These need `google-protobuf` and the `protoc` output in `examples/`, because the whole point of this
# dispatcher is that its schema comes from the descriptor. Both are `rescue`d into a skip rather than a
# failure, so the suite still runs for someone who has neither -- the SDK is stdlib-only, and this file
# is the exception that proves it.

require 'minitest/autorun'

require_relative '../lib/volucer'

require_relative 'grpc_fixtures'

class FramerTest < Minitest::Test
  def test_a_framed_message_round_trips
    assert_equal 'abc'.b, Volucer::Grpc.unframe(Volucer::Grpc.frame('abc'))
    assert_equal "\x00\x00\x00\x00\x03abc".b, Volucer::Grpc.frame('abc')
  end

  def test_an_empty_body_is_the_default_message
    assert_equal ''.b, Volucer::Grpc.unframe(''.b)
  end

  def test_a_truncated_header_is_invalid_argument
    error = assert_raises(Volucer::Grpc::GrpcStatusException) { Volucer::Grpc.unframe("\x00\x00".b) }
    assert_equal Volucer::Grpc::INVALID_ARGUMENT, error.status
  end

  def test_the_compressed_flag_is_unimplemented
    error = assert_raises(Volucer::Grpc::GrpcStatusException) { Volucer::Grpc.unframe("\x01\x00\x00\x00\x00".b) }
    assert_equal Volucer::Grpc::UNIMPLEMENTED, error.status
  end

  def test_a_declared_length_that_does_not_match_is_invalid_argument
    error = assert_raises(Volucer::Grpc::GrpcStatusException) { Volucer::Grpc.unframe("\x00\x00\x00\x00\x05ab".b) }
    assert_equal Volucer::Grpc::INVALID_ARGUMENT, error.status
    assert_includes error.message, 'declares 5'
  end

  def test_a_compressed_reply_is_never_produced
    assert_equal 0, Volucer::Grpc.frame('x').getbyte(0)
  end
end

class StatusTest < Minitest::Test
  def test_every_code_has_a_named_constructor
    {
      cancelled: 1, unknown: 2, invalid_argument: 3, deadline_exceeded: 4, not_found: 5,
      already_exists: 6, permission_denied: 7, resource_exhausted: 8, failed_precondition: 9,
      aborted: 10, out_of_range: 11, unimplemented: 12, internal: 13, unavailable: 14,
      data_loss: 15, unauthenticated: 16
    }.each do |name, code|
      error = Volucer::Grpc::GrpcStatusException.public_send(name, 'x')
      assert_equal code, error.status, name.to_s
      assert_equal Volucer::Grpc::NAMES[code], error.status_name
    end
  end

  def test_a_default_status_is_internal
    assert_equal Volucer::Grpc::INTERNAL, Volucer::Grpc::GrpcStatusException.new('x').status
  end
end

class RequestPathTest < Minitest::Test
  def method_for(uri)
    Volucer::Request.new(method: 'POST', uri: uri).grpc_method
  end

  def test_a_call_path_is_two_protobuf_identifiers
    assert_equal %w[greeter.v1.Greeter SayHello], method_for('/greeter.v1.Greeter/SayHello')
  end

  def test_a_query_string_is_refused_rather_than_stripped
    assert_nil method_for('/greeter.v1.Greeter/SayHello?x=1'),
               'a ? is not a byte a protobuf identifier may contain'
  end

  def test_an_absolute_form_target_is_reduced_to_its_path
    assert_equal %w[test.Echo SayHello], method_for('http://host/test.Echo/SayHello')
  end

  def test_a_scheme_in_the_query_is_not_read_as_the_path
    assert_nil method_for('/foo?x=http://evil/greeter.v1.Greeter/SayHello')
  end

  def test_shapes_that_are_not_call_paths
    ['/not-a-path', '/a/b/c', '//Hello', '/svc/', '/1bad/Method', '/svc/Me-thod', ''].each do |uri|
      assert_nil method_for(uri), uri
    end
  end

  def test_cookies_are_parsed_and_the_first_of_a_repeated_name_wins
    request = Volucer::Request.new(method: 'GET', uri: '/', headers: [['cookie', 'a=1; b=2; a=3; noeq']])
    assert_equal({ 'a' => '1', 'b' => '2' }, request.cookies)
  end

  def test_a_percent_that_is_not_an_escape_is_kept_rather_than_raising
    request = Volucer::Request.new(method: 'GET', uri: '/', headers: [['cookie', 'theme=100%']])

    assert_equal({ 'theme' => '100%' }, request.cookies,
                 '% is a legal cookie-octet, so this must not raise')
  end

  def test_a_target_with_an_invalid_byte_is_not_a_call_path
    assert_nil Volucer::Request.new(method: 'POST', uri: "/svc/Method\xFF".b).grpc_method
  end

  def test_a_content_type_with_an_invalid_byte_is_not_a_grpc_call_rather_than_an_exception
    request = Volucer::Request.new(method: 'POST', uri: '/svc/Method',
                                   headers: [['content-type', "application/grpc\xFF".b]])

    refute request.grpc?, 'asking the question must not raise'
  end
end

class GrpcResponseTest < Minitest::Test
  def test_a_success_is_a_200_with_a_status_header
    response = Volucer::GrpcResponse.message(Volucer::Grpc.frame('ab')).to_response

    assert_equal 200, response.status
    assert_equal [['Content-Type', 'application/grpc+proto'], ['grpc-status', '0']], response.headers
    assert_equal Volucer::Grpc.frame('ab'), response.body
  end

  def test_a_failure_carries_its_reason
    response = Volucer::GrpcResponse.fail(Volucer::Grpc::NOT_FOUND, 'gone').to_response

    assert_equal 200, response.status, 'a gRPC failure is still a 200'
    assert_includes response.headers, %w[grpc-status 5]
    assert_includes response.headers, ['grpc-message', 'gone']
    assert_equal ''.b, response.body
  end

  def test_no_reason_means_no_message_header
    response = Volucer::GrpcResponse.fail(Volucer::Grpc::INTERNAL).to_response

    refute_includes response.headers.map(&:first), 'grpc-message'
  end
end

if HAVE_PROTOBUF
  class DescriptorDispatchTest < Minitest::Test
    include GrpcTestHelpers

    def test_registration_reads_the_methods_from_the_descriptor
      dispatcher = dispatcher_for(EchoService.new)

      assert_equal [SERVICE], dispatcher.services
      assert dispatcher.has?(SERVICE)
    end

    def test_a_good_call_answers_with_a_framed_message
      dispatcher = dispatcher_for(EchoService.new)
      reply = dispatcher.handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert reply.ok?, "status #{reply.status} #{reply.reason}"
      assert_equal 'hello:ada', decode(reply).message
    end

    def test_metadata_reaches_the_handler
      handler = EchoService.new
      dispatcher = dispatcher_for(handler)
      dispatcher.handle(call_request('SayHello', body: Volucer::Grpc.frame(hello), headers: [['x-trace-id', 'abc123']]))

      assert_equal 'abc123', handler.seen.metadata_value('x-trace-id')
      assert_equal '192.0.2.10', handler.seen.peer_address
      assert handler.seen.secure?
    end

    def test_the_http_envelope_is_not_metadata
      handler = EchoService.new
      dispatcher = dispatcher_for(handler)
      dispatcher.handle(
        call_request('SayHello', body: Volucer::Grpc.frame(hello),
                                 headers: [['content-length', '9'], ['user-agent', 'grpc-ruby'], ['x-real', '1']])
      )

      assert_equal({ 'x-real' => '1' }, handler.seen.metadata)
    end

    def test_a_subset_of_the_schema_is_allowed
      dispatcher = dispatcher_for(PartialService.new)
      reply = dispatcher.handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert reply.ok?
    end

    def test_a_method_the_handler_does_not_implement_is_unimplemented
      dispatcher = dispatcher_for(PartialService.new)
      reply = dispatcher.handle(call_request('Refuse', body: Volucer::Grpc.frame(hello)))

      assert_equal Volucer::Grpc::UNIMPLEMENTED, reply.status
      assert_includes reply.reason, 'Refuse'
    end

    def test_a_handler_that_implements_nothing_in_the_schema_is_refused_at_registration
      error = assert_raises(ArgumentError) { dispatcher_for(OffSchemaService.new) }

      assert_includes error.message, 'implements none of'
      assert_includes error.message, 'say_hello', 'the message names what the schema declares'
    end

    def test_an_unregistered_service_is_unimplemented
      dispatcher = dispatcher_for(EchoService.new)
      reply = dispatcher.handle(call_request('SayHello', uri: '/other.Service/SayHello'))

      assert_equal Volucer::Grpc::UNIMPLEMENTED, reply.status
      assert_includes reply.reason, SERVICE, 'the message names what is registered'
    end

    def test_a_path_that_is_not_a_call_is_invalid_argument
      dispatcher = dispatcher_for(EchoService.new)
      reply = dispatcher.handle(call_request('SayHello', uri: '/not-a-path'))

      assert_equal Volucer::Grpc::INVALID_ARGUMENT, reply.status
    end

    def test_an_unframed_body_is_invalid_argument
      dispatcher = dispatcher_for(EchoService.new)
      reply = dispatcher.handle(call_request('SayHello', body: 'not-a-frame'))

      assert_equal Volucer::Grpc::INVALID_ARGUMENT, reply.status
    end

    def test_a_status_exception_carries_its_code_and_message
      reply = dispatcher_for(FailingService.new).handle(call_request('Refuse', body: Volucer::Grpc.frame(hello)))

      assert_equal Volucer::Grpc::PERMISSION_DENIED, reply.status
      assert_equal 'refused: ada', reply.reason
    end

    def test_an_unexpected_exception_is_internal_and_hides_the_detail
      reported = []
      dispatcher = dispatcher_for(FailingService.new, report: ->(message, error) { reported << [message, error] })
      reply = dispatcher.handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert_equal Volucer::Grpc::INTERNAL, reply.status
      assert_equal 'the application failed while serving this call', reply.reason
      refute_includes reply.reason, 'postgres', 'the exception message never reaches the client'
      assert_equal 1, reported.size
      assert_includes reported.first.first, 'postgres', 'but it does reach the reporter'
    end

    def test_a_reporter_that_raises_does_not_escape_handle
      broken = ->(_message, _error) { raise IOError, 'the log destination is gone' }
      reply = dispatcher_for(FailingService.new, report: broken).handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert_equal Volucer::Grpc::INTERNAL, reply.status, 'handle must never raise'
    end

    def test_a_reply_of_the_wrong_type_is_internal
      wrong = Class.new do
        def say_hello(_ctx, _request)
          'not a message'
        end
        def self.name = 'WrongReplyService'
      end
      reply = dispatcher_for(wrong.new).handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert_equal Volucer::Grpc::INTERNAL, reply.status
      assert_includes reply.reason, 'HelloReply'
    end

    def test_the_resolver_builds_a_class_handler_once
      seen = []
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(
        resolver: lambda do |klass|
          seen << klass
          klass.new
        end
      )
      # `EchoService` implements only the schema's `say_hello` and `refuse`.
      dispatcher.service(SERVICE, EchoService)

      assert_equal [EchoService], seen, 'the resolver is called at registration'

      dispatcher.handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert_equal [EchoService], seen, 'and not again per call'
    end

    def test_a_resolver_that_returns_the_wrong_type_is_refused
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(_klass) { Object.new })
      error = assert_raises(ArgumentError) { dispatcher.service(SERVICE, EchoService) }

      assert_includes error.message, 'instance of it'
    end

    def test_an_unknown_service_name_is_refused_at_registration
      error = assert_raises(ArgumentError) { dispatcher_for(EchoService.new, 'no.such.Service') }

      assert_includes error.message, 'not a gRPC service'
    end

    def test_a_body_that_is_framed_but_not_that_message_is_invalid_argument
      dispatcher = dispatcher_for(EchoService.new)
      reply = dispatcher.handle(call_request('SayHello', body: Volucer::Grpc.frame("\xff\xff\xff".b)))

      assert_equal Volucer::Grpc::INVALID_ARGUMENT, reply.status,
                   "a message the client could not have encoded correctly is the client's fault"
      assert_includes reply.reason, 'could not be parsed'
    end

    def test_object_methods_do_not_count_as_implemented_rpcs
      # `Send` snake_cases to `send` and `Class` to `class`, both of which every object responds to.
      # Binding them would dispatch `Object#send` and report the resulting TypeError as an
      # application failure, so "a method the handler does not implement answers UNIMPLEMENTED"
      # would be false. Asserted through a descriptor that really declares those names, because a
      # test of the helper alone would not notice the rule being skipped where it is used.
      fake_method = Struct.new(:name, :input_type, :output_type)
      real = Google::Protobuf::DescriptorPool.generated_pool.lookup(SERVICE)
      message = real.file_descriptor # only used for its type name
      input = Struct.new(:name).new('greeter.v1.HelloRequest')
      output = Struct.new(:name).new('greeter.v1.HelloReply')

      handler = Class.new do
        def say_hello(_ctx, request)
          Greeter::V1::HelloReply.new(message: "hi #{request.name}")
        end

        def self.name = 'CollidingService'
      end.new

      descriptor = [fake_method.new('Send', input, output),
                    fake_method.new('Class', input, output),
                    fake_method.new('SayHello', input, output)]

      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new })
      table = dispatcher.send(:methods_of, descriptor, handler, SERVICE)

      assert_equal ['SayHello'], table.keys,
                   'only the RPC the handler actually defines may be bound'
    end

    def test_a_mixin_supplied_rpc_is_bound
      shared = Module.new do
        def say_hello(_ctx, request)
          Greeter::V1::HelloReply.new(message: "mixed #{request.name}")
        end
      end
      handler = Class.new do
        include shared
        def self.name = 'MixedService'
      end

      reply = dispatcher_for(handler.new).handle(call_request('SayHello', body: Volucer::Grpc.frame(hello)))

      assert reply.ok?, "status #{reply.status} #{reply.reason}"
      assert_equal 'mixed ada', decode(reply).message
    end

    def test_a_target_that_is_not_valid_utf8_is_not_a_call_path_rather_than_an_exception
      dispatcher = dispatcher_for(EchoService.new)
      reply = dispatcher.handle(call_request('SayHello', uri: "/#{SERVICE}/SayHello\xFF".b))

      assert_equal Volucer::Grpc::INVALID_ARGUMENT, reply.status
    end
  end

  class RegistryTest < Minitest::Test
    include GrpcTestHelpers

    def test_a_project_with_no_file_is_unchanged
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new })

      Dir.mktmpdir do |root|
        assert_same dispatcher, Volucer::Grpc.load(dispatcher, root)
      end

      assert_empty dispatcher.services
    end

    def test_a_file_registers_services
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new })

      Dir.mktmpdir do |root|
        File.write(File.join(root, Volucer::Grpc::FILE), <<~RUBY)
          lambda do |rpc|
            rpc.service('greeter.v1.Greeter', Object.const_get(:EchoService))
          end
        RUBY

        Volucer::Grpc.load(dispatcher, root)
      end

      assert dispatcher.has?(SERVICE)
    end

    def test_a_file_without_a_callable_is_refused
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new })

      Dir.mktmpdir do |root|
        File.write(File.join(root, Volucer::Grpc::FILE), "SOMETHING = 1\n")

        error = assert_raises(RuntimeError) { Volucer::Grpc.load(dispatcher, root) }
        assert_includes error.message, Volucer::Grpc::FILE
      end
    end
  end
else
  class ProtobufMissingTest < Minitest::Test
    def test_the_dispatcher_names_the_missing_dependency
      dispatcher = Volucer::Grpc::ServiceDispatcher.new(resolver: ->(klass) { klass.new })
      error = assert_raises(ArgumentError) { dispatcher.service('greeter.v1.Greeter', Class.new) }

      assert_includes error.message, 'google-protobuf'
    end
  end
end
