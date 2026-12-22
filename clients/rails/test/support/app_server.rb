# frozen_string_literal: true

require "rack/mock"
require "webrick"

# Serves the dummy Rails app over HTTP (for z_strawberries:check, which POSTs to the
# perform URL like the server does).
class AppServer
  attr_reader :url

  def initialize(app)
    @server = WEBrick::HTTPServer.new(BindAddress: "127.0.0.1", Port: 0, Logger: WEBrick::Log.new(nil, 0),
                                      AccessLog: [])
    @server.mount_proc("/") do |req, res|
      env = { "CONTENT_TYPE" => req.content_type.to_s, input: req.body.to_s }
      req.header.each { |name, values| env["HTTP_#{name.upcase.tr("-", "_")}"] = values.first }
      response = Rack::MockRequest.new(app).request(req.request_method, req.path, env)
      res.status = response.status
      res["Content-Type"] = response.headers["content-type"] || response.headers["Content-Type"]
      res.body = response.body
    end
    @url = "http://127.0.0.1:#{@server.config[:Port]}"
    @thread = Thread.new { @server.start }
  end

  def shutdown
    @server.shutdown
    @thread.join(5)
  end
end
