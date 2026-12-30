# frozen_string_literal: true

# The request and response objects a Ruby worker's handler sees.
#
# These are the SDK's own types rather than Rack's, because the SDK must work with every
# Ruby web stack and none of them owns the wire. `Volucer::Rack.env` turns a Request into a
# Rack environment; a framework adapter is that environment, not these objects.

require 'json'
require 'uri'

module Volucer
  # One field of the optional `client_cert` object in a request head, or `''`.
  #
  # The server sends `client_cert: { subject, cn }` only for a verified client certificate, so an
  # absent or malformed object reads as no certificate rather than as an error.
  def self.client_cert_field(metadata, key)
    cert = metadata['client_cert']
    return '' unless cert.is_a?(Hash)

    cert.fetch(key, '').to_s
  end

  # One event on a WebSocket connection, as a Ruby handler sees it.
  #
  # A connection is **not** a process. The server owns the socket and parses RFC 6455 frames, so a
  # thousand idle connections hold no Ruby process at all; a message arrives here as an ordinary
  # request, occupies a worker for as long as the block runs, and is released. That is the whole
  # reason this object exists rather than a socket.
  #
  #   worker.on_websocket do |socket, worker|
  #     case socket.event
  #     when Volucer::WebSocket::OPEN
  #       socket.join('lobby')            # membership lives in the server's registry
  #       nil
  #     when Volucer::WebSocket::MESSAGE
  #       socket.json['text']            # the return value becomes the reply frame
  #     else
  #       nil                            # CLOSE: free per-connection state here
  #     end
  #   end
  #   worker.run(&serve_page)            # one worker, one loop, pages and sockets
  class WebSocket
    # The handshake completed and the connection is live. Where an application authenticates:
    # `uri` and `headers` are the client's own.
    OPEN = 'open'
    # One message arrived. `payload` is its bytes, and the block's return value is the reply.
    MESSAGE = 'message'
    # The connection ended, for any reason including a deploy. No reply is sent.
    CLOSE = 'close'

    # The four close codes an application may send, by number.
    #
    # The protocol's own codes belong to the framing layer, and `1005`/`1006` may not be sent at all
    # ? so an application that wants to refuse a message is given `1008`, which is what the
    # specification defines it for.
    APPLICATION_CLOSE_CODES = [1000, 1001, 1008, 1011].freeze

    attr_reader :site, :connection, :uri, :event, :payload, :protocol, :headers

    # The user the server's `basic_auth` admitted the handshake for, or `''`. The same on every
    # event of the connection: the handshake is the only request the client sends.
    attr_reader :remote_user

    # The verified client certificate's subject DN, or `''` when the connection presented none.
    # The same on every event of the connection, like `remote_user`.
    attr_reader :client_cert_subject

    # The verified client certificate's common name, or `''` when it has none.
    attr_reader :client_cert_cn

    def initialize(
      calls:, site: '', connection: 0, uri: '/', event: MESSAGE, payload: +'', binary: false,
      protocol: nil, headers: [], remote_user: '', client_cert_subject: '', client_cert_cn: ''
    )
      @calls = calls
      @site = site
      @connection = connection
      @uri = uri
      @event = event
      @payload = payload.b
      @binary = binary
      @protocol = protocol
      @headers = headers
      @remote_user = remote_user
      @client_cert_subject = client_cert_subject
      @client_cert_cn = client_cert_cn
    end

    # Build one from a request head, or `nil` when the request is not an event.
    #
    # One place, so the wire spelling ? `websocket.connection`, `.kind`, `.binary` ? lives in one
    # place rather than in every caller.
    def self.from(metadata, body, calls)
      event = metadata['websocket']
      return nil unless event.is_a?(Hash)

      new(
        calls: calls,
        site: self.header_value(metadata, 'x-volucer-site').to_s,
        connection: event.fetch('connection', 0).to_i,
        uri: metadata.fetch('uri', '/').to_s,
        event: event.fetch('kind', MESSAGE).to_s,
        payload: body,
        binary: event['binary'] == true,
        protocol: self.header_value(metadata, 'sec-websocket-protocol'),
        headers: self.pairs(metadata['headers']),
        remote_user: metadata.fetch('remote_user', '').to_s,
        client_cert_subject: Volucer.client_cert_field(metadata, 'subject'),
        client_cert_cn: Volucer.client_cert_field(metadata, 'cn')
      )
    end

    # A `[[name, value], ?]` field as pairs, dropping anything malformed.
    def self.pairs(value)
      return [] unless value.is_a?(Array)

      value.filter_map do |pair|
        [pair[0].to_s, pair[1].to_s] if pair.is_a?(Array) && pair.length == 2
      end
    end

    # A header's value from a request head, case-insensitively.
    def self.header_value(metadata, name)
      lowered = name.downcase
      self.pairs(metadata['headers']).each do |key, value|
        return value if key.downcase == lowered
      end
      nil
    end

    # Whether the message arrived as a binary frame.
    def binary?
      @binary
    end

    # The payload decoded as UTF-8, with replacement rather than an exception.
    def text
      @payload.dup.force_encoding(Encoding::UTF_8).scrub
    end

    # The payload decoded as JSON, or `nil` when it is not JSON.
    #
    # `nil` rather than an exception: a text frame is not required to be JSON, and a block that
    # raised on a malformed message would take a connection down for a client's mistake. An
    # application that *requires* JSON should check and call `close(1008)`.
    def json
      return nil if @payload.empty?

      JSON.parse(@payload)
    rescue JSON::ParserError
      nil
    end

    # A header's value, case-insensitively, or `nil`.
    def header(name)
      lowered = name.downcase
      @headers.each { |key, value| return value if key.downcase == lowered }
      nil
    end

    # The query string's parameters, decoded.
    def query
      mark = @uri.index('?')
      return {} if mark.nil?

      URI.decode_www_form(@uri[(mark + 1)..]).to_h
    rescue ArgumentError
      {}
    end

    # Send a message to **this** connection.
    #
    # `binary` defaults to the type the peer last sent, which makes a reply to a text message a text
    # message without the block saying so.
    def send(payload, binary = nil)
      send_to(@connection, payload, binary.nil? ? @binary : binary)
    end

    # Send a message to **another** connection, by id.
    def send_to(connection, payload, binary = false)
      @calls.call('websocket.send', {
                    'connection' => connection,
                    'data' => self.class.encode(payload),
                    'binary' => binary
                  })
    end

    # Send a message to every connection in a channel, optionally skipping one.
    #
    # **One call, N sockets, no Ruby per recipient.** The answer names how many were reached and, in
    # `'closed'`, which could not keep up and are being disconnected with `1011`.
    def publish(channel, payload, binary = false, except_: nil)
      params = {
        'channel' => channel,
        'data' => self.class.encode(payload),
        'binary' => binary
      }
      params['except'] = except_ unless except_.nil?
      @calls.call('websocket.publish', params)
    end

    # Join a channel, so a `publish` reaches this connection.
    #
    # **Membership is the server's, not this object's**: a publish from *another* connection's block
    # ? or from a cron script over `[rpc]` ? has to see it, so the list lives in the connection
    # registry.
    def join(channel)
      @calls.call('websocket.join', { 'connection' => @connection, 'channel' => channel })
    end

    # Leave a channel.
    def leave(channel)
      @calls.call('websocket.leave', { 'connection' => @connection, 'channel' => channel })
    end

    # The channels this connection is in.
    def channels
      @calls.call('websocket.channelsOf', { 'connection' => @connection })['channels']
    end

    # Close this connection with a code.
    def close(code = 1000, reason = '')
      unless APPLICATION_CLOSE_CODES.include?(code)
        raise ArgumentError,
              "#{code} is not a close code an application may send; the codes are " \
              "#{APPLICATION_CLOSE_CODES.join(', ')}"
      end

      params = { 'connection' => @connection, 'code' => code }
      params['reason'] = reason unless reason.empty?
      @calls.call('websocket.close', params)
    end

    # Base64 of a payload, which is how a frame's bytes travel in a JSON parameter.
    #
    # `Array#pack('m0')` rather than the `base64` library: that stopped being a default gem in
    # Ruby 3.4, so requiring it fails under bundler on a modern Ruby -- which is why `services.rb`
    # already does it this way. `m0` is the strict, padded form, so the two agree exactly.
    def self.encode(payload)
      raw = payload.is_a?(String) ? payload.b : payload.to_s.b
      [raw].pack('m0')
    end
  end

  # One request, as it arrived on the channel.
  #
  # `headers` is a list of pairs rather than a Hash, because the same name may arrive twice
  # and the order is the client's. `#header` is the ordered lookup and `#header_map` is the
  # collapsed form a Rack environment needs.
  class Request
    attr_reader :method, :uri, :protocol, :headers, :remote_addr, :script_filename, :body
    attr_reader :https
    # The user volucer's `basic_auth` admitted, or an empty string.
    attr_reader :remote_user
    # The verified client certificate's subject DN, or an empty string.
    attr_reader :client_cert_subject
    # The verified client certificate's common name, or an empty string.
    attr_reader :client_cert_cn

    def initialize(
      method: 'GET', uri: '/', protocol: 'HTTP/1.1', headers: [], remote_addr: '',
      script_filename: '', https: false, body: +'', remote_user: '', client_cert_subject: '',
      client_cert_cn: ''
    )
      @method = method
      @uri = uri
      @protocol = protocol
      @headers = headers
      @remote_addr = remote_addr
      @script_filename = script_filename
      @https = https
      @body = body
      @remote_user = remote_user
      @client_cert_subject = client_cert_subject
      @client_cert_cn = client_cert_cn
    end

    def https?
      @https
    end

    # The first value of a header, case-insensitively, or nil.
    def header(name)
      lowered = name.downcase
      @headers.each { |key, value| return value if key.downcase == lowered }
      nil
    end

    # Every header as a name => value map, repeated names joined with a comma.
    #
    # Repeated names are joined rather than overwritten, because that is what a repeated
    # HTTP field means. `Set-Cookie` is the exception and it is a *response* header, so the
    # response side keeps the pair list instead.
    def header_map
      @headers.each_with_object({}) do |(key, value), collapsed|
        collapsed[key] = collapsed.key?(key) ? "#{collapsed[key]}, #{value}" : value
      end
    end

    # The path, without the query string.
    def path
      @uri.split('?', 2).first
    end

    # Everything after the first `?`, or an empty string.
    def query_string
      _, _, query = @uri.partition('?')
      query
    end

    # The query string as a Hash, later values winning.
    def query
      URI.decode_www_form(query_string).to_h
    rescue ArgumentError
      {}
    end

    def content_type
      header('content-type')
    end

    # The cookies the client sent.
    #
    # A worker has no CGI environment, so an application reading a session off a request needs this
    # rather than a superglobal. A repeated name keeps the first value, which is what a CGI
    # environment would have done.
    def cookies
      raw = header('cookie')
      return {} if raw.nil? || raw.empty?

      raw.split(';').each_with_object({}) do |pair, found|
        name, separator, value = pair.partition('=')
        next if separator.empty?

        name = decode_component(name.strip)
        next if name.empty? || found.key?(name)

        found[name] = decode_component(value)
      end
    end

    # Percent-decode a cookie component, keeping the raw text when it is not valid.
    #
    # `%` is a legal cookie-octet, and `URI.decode_www_form_component` raises on one that is not
    # followed by two hex digits -- so a client sending `theme=100%` would otherwise make every call
    # that reads a session fail. PHP's `urldecode` and Python's `unquote` both leave such text alone,
    # which is the behaviour the other SDKs already have.
    def decode_component(text)
      URI.decode_www_form_component(text)
    rescue ArgumentError
      text
    end

    # The gRPC `[service, method]` from `/service/method`, or nil if the path is not one.
    #
    # An absolute-form target (`http://host/pkg.Service/Method`) is reduced to its path first, because
    # a proxy may forward one. Everything after the path is **kept**, deliberately: gRPC addresses a
    # method by its path alone, so a query string is not part of a call, and
    # `/pkg.Service/Method?x=1` is refused rather than silently tolerated -- `?` is not a byte a
    # protobuf identifier may contain, so the strict identifier rule already covers it.
    #
    # A call path is exactly two segments, and both must be dot-separated protobuf identifiers --
    # case-sensitive, `[A-Za-z_][A-Za-z0-9_]*` per part. The server only routes well-formed paths to a
    # worker, so a failure here is a client that built the path wrong, and the dispatcher answers
    # `INVALID_ARGUMENT` rather than guessing.
    def grpc_method
      return nil unless @uri.valid_encoding?

      path = (@uri.include?('://') ? URI.parse(@uri).path.to_s : @uri).to_s
      return nil unless path.valid_encoding? && path.start_with?('/')

      service, separator, method = path[1..].partition('/')
      return nil if separator.empty? || method.empty? || method.include?('/')
      return nil unless proto_name?(service) && proto_name?(method)

      [service, method]
    rescue URI::InvalidURIError, ArgumentError, Encoding::CompatibilityError
      # A target that is not a valid encoding is not a call path, and asking the question must not
      # raise: `handle` is documented never to, and a request that arrives as arbitrary bytes is
      # exactly what a hostile client sends.
      nil
    end

    # Whether this request is a gRPC call.
    #
    # The media type decides, on both sides of the channel — see `docs/worker-protocol.md`.
    # A worker that serves both HTTP routes and gRPC services is the ordinary shape, so this
    # is the question an adapter asks rather than something the loop decides for it.
    def grpc?
      # `strip` raises on a header value that is not a valid encoding, and `serve`'s failure path asks
      # this question again -- so an answer that cannot be computed is `false` rather than an
      # exception, both here and there.
      media_type = (content_type || '').to_s
      return false unless media_type.valid_encoding?

      media_type = media_type.strip.downcase
      return false unless media_type.start_with?('application/grpc')

      rest = media_type['application/grpc'.length..] || ''
      rest.empty? || [';', '+', '-'].include?(rest[0])
    end

    private

    # Whether a dot-separated name contains valid, case-sensitive protobuf identifiers.
    def proto_name?(name)
      return false if name.nil? || name.empty?

      name.split('.').all? { |part| part.match?(/\A[A-Za-z_][A-Za-z0-9_]*\z/) }
    end
  end

  # A response the SDK will send.
  #
  # Header order is preserved as given, because the server relays it verbatim and two
  # `Set-Cookie` headers are two cookies.
  class Response
    attr_accessor :status, :headers, :body

    def initialize(status = 200, headers = [], body = +'')
      @status = status
      @headers = headers
      @body = body.b
    end

    def self.text(body, status = 200)
      new(status, [['Content-Type', 'text/plain; charset=utf-8']], body)
    end

    def self.html(body, status = 200)
      new(status, [['Content-Type', 'text/html; charset=utf-8']], body)
    end

    def self.json(value, status = 200)
      new(status, [['Content-Type', 'application/json']], JSON.generate(value))
    end

    def with_header(name, value)
      @headers << [name, value]
      self
    end

    def with_status(status)
      @status = status
      self
    end

    def with_body(body)
      @body = body.b
      self
    end
  end

  # One unit of queued work, as a consumer sees it.
  #
  # A job is a separate exchange from a request rather than a flag on one, because the two
  # differ in what an application may assume: a request handler is expected to reset what
  # the last one left behind, and a consumer is expected to keep its connection pool and
  # warm caches across jobs.
  class Job
    attr_reader :pipeline, :id, :task, :headers, :attempts, :body

    def initialize(pipeline: '', id: '', task: '', headers: [], attempts: 0, body: +'')
      @pipeline = pipeline
      @id = id
      @task = task
      @headers = headers
      @attempts = attempts
      @body = body
    end
  end
end
