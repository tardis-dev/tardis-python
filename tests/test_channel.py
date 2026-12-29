from tardis_dev import Channel


def test_channel_normalizes_symbols():
    assert Channel("trade", ["ETHUSD", "BTCUSD"]).symbols == ("BTCUSD", "ETHUSD")
    assert Channel("trade").symbols is None
