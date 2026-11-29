"""NDJSON framing across independent asyncio and protocol limits."""

import asyncio

import pytest

from cambium.ipc import MAX_LINE_BYTES, MessageTooLong, read_message


class _FixedLimitReader(asyncio.StreamReader):
    def __setattr__(self, name, value):
        if name == "_limit" and hasattr(self, name):
            raise AssertionError("the reader's configured limit must not change")
        super().__setattr__(name, value)


@pytest.mark.parametrize("stream_limit", [8, 64, 256])
def test_read_message_independent_limits(stream_limit):
    async def scenario():
        reader = _FixedLimitReader(limit=stream_limit)
        frame = b'{"value":"' + b"x" * 51 + b'"}\n'
        assert len(frame) == 64
        reader.feed_data(b"\nnot-json\n[]\n" + frame + frame + b"{}\n")
        reader.feed_eof()
        assert await read_message(reader, limit=64) == {"value": "x" * 51}
        assert await read_message(reader, limit=64) == {"value": "x" * 51}
        assert await read_message(reader, limit=64) == {}
        assert await read_message(reader, limit=64) is None

    asyncio.run(scenario())


@pytest.mark.parametrize("stream_limit", [8, 64, 256])
@pytest.mark.parametrize("extra", [1, 2, 200])
def test_oversize_drains_only_rejected_line(stream_limit, extra):
    async def scenario():
        reader = asyncio.StreamReader(limit=stream_limit)
        frame = b'{"value":"' + b"x" * (51 + extra) + b'"}\n'
        reader.feed_data(frame + b'{"next":true}\n')
        reader.feed_eof()
        with pytest.raises(MessageTooLong) as exc:
            await read_message(reader, limit=64)
        assert exc.value.length > 64
        assert await read_message(reader, limit=64) == {"next": True}
        assert await read_message(reader, limit=64) is None

    asyncio.run(scenario())


@pytest.mark.parametrize("stream_limit", [8, 64, 256])
@pytest.mark.parametrize("length", [64, 65, 200])
def test_unterminated_eof(stream_limit, length):
    async def scenario():
        reader = asyncio.StreamReader(limit=stream_limit)
        reader.feed_data(b"x" * length)
        reader.feed_eof()
        if length > 64:
            with pytest.raises(MessageTooLong):
                await read_message(reader, limit=64)
        else:
            assert await read_message(reader, limit=64) is None
        assert await read_message(reader, limit=64) is None

    asyncio.run(scenario())


def test_fragmented_default_cap_and_recovery():
    async def scenario():
        reader = asyncio.StreamReader(limit=4096)
        payload = b"x" * (MAX_LINE_BYTES - 13)
        frame = b'{"value":"' + payload + b'"}\n'
        assert len(frame) == MAX_LINE_BYTES

        async def feed():
            for data in (frame, frame[:-1] + b"xx\n", b'{"next":true}\n'):
                for offset in range(0, len(data), 8192):
                    reader.feed_data(data[offset : offset + 8192])
                    await asyncio.sleep(0)
            reader.feed_eof()

        producer = asyncio.create_task(feed())
        assert await read_message(reader) == {"value": payload.decode()}
        with pytest.raises(MessageTooLong):
            await read_message(reader)
        assert await read_message(reader) == {"next": True}
        assert await read_message(reader) is None
        await producer

    asyncio.run(scenario())
