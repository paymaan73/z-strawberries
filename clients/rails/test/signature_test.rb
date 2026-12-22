# frozen_string_literal: true

require "test_helper"

class SignatureTest < ActiveSupport::TestCase
  Signature = ZStrawberries::Rails::Signature
  BODY = '{"kind":"activejob","job":"{}"}'

  def verify(header:, timestamp: 1_800_000_000, secrets: ["s1"], body: BODY, now: 1_800_000_000)
    Signature.verify!(secrets: secrets, header: header, timestamp: timestamp.to_s, body: body, now: now)
  end

  test "sign is hex HMAC-SHA256 over timestamp, a dot and the raw body" do
    expected = OpenSSL::HMAC.hexdigest("SHA256", "s1", "1800000000.#{BODY}")
    assert_equal expected, Signature.sign("s1", 1_800_000_000, BODY)
    assert_equal "v1=#{expected}", Signature.header(["s1"], 1_800_000_000, BODY)
  end

  test "a valid signature verifies" do
    assert verify(header: Signature.header(["s1"], 1_800_000_000, BODY))
  end

  test "rotation: any v1 value against any configured secret" do
    two = Signature.header(%w[new old], 1_800_000_000, BODY)
    assert verify(header: two, secrets: ["old"])
    assert verify(header: two, secrets: ["new"])
    assert verify(header: Signature.header(["old"], 1_800_000_000, BODY), secrets: %w[new old])
    assert verify(header: "v1=deadbeef, #{Signature.header(["s1"], 1_800_000_000, BODY)}")
  end

  test "a stale or future timestamp is refused" do
    header = Signature.header(["s1"], 1_800_000_000, BODY)
    assert verify(header: header, now: 1_800_000_300)
    error = assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, now: 1_800_000_301) }
    assert_match(/301 s off/, error.message)
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, now: 1_799_999_000) }
  end

  test "a missing header or timestamp is refused" do
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: nil) }
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: "") }
    header = Signature.header(["s1"], 1_800_000_000, BODY)
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, timestamp: "") }
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, timestamp: "12abc") }
  end

  test "a tampered body, a wrong secret or another scheme is refused" do
    header = Signature.header(["s1"], 1_800_000_000, BODY)
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, body: "#{BODY} ") }
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, secrets: ["s2"]) }
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header.sub("v1=", "v0=")) }
    assert_raises(ZStrawberries::Rails::SignatureError) { verify(header: header, timestamp: 1_800_000_001) }
  end
end
