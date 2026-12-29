from pytest_mock import MockerFixture

from django_valkey.simple_cache import SimpleCache


def test_default_timeout(mocker: MockerFixture):
    cache = SimpleCache("valkey://localhost", {"TIMEOUT": 73})
    client = mocker.patch.object(cache, "get_client").return_value
    key = cache.make_key("key")

    cache.add("key", 1)
    client.set.assert_called_once_with(key, 1, ex=73, nx=True)
    cache.set("key", 2)
    client.set.assert_called_with(key, 2, ex=73)
    cache.touch("key")
    client.expire.assert_called_once_with(key, 73)


def test_default_timeout_none(mocker: MockerFixture):
    cache = SimpleCache("valkey://localhost", {"TIMEOUT": None})
    client = mocker.patch.object(cache, "get_client").return_value
    key = cache.make_key("key")

    cache.set("key", 1)
    client.set.assert_called_once_with(key, 1, ex=None)
    cache.touch("key")
    client.persist.assert_called_once_with(key)


def test_zero_default_timeout_preserves_existing_key_on_add(mocker: MockerFixture):
    cache = SimpleCache("valkey://localhost", {"TIMEOUT": 0})
    client = mocker.patch.object(cache, "get_client").return_value
    client.set.return_value = None

    assert cache.add("key", 1) is False
    client.set.assert_called_once_with(cache.make_key("key"), 1, nx=True)
    client.delete.assert_not_called()
