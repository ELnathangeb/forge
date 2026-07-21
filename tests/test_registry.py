import pytest

from forge.registry import TaskRegistry


@pytest.fixture
def registry():
    return TaskRegistry()


def test_register_uses_function_name_by_default(registry):
    @registry.register()
    def send_email():
        pass

    assert registry.get("send_email") is send_email
    assert "send_email" in registry.list_tasks()


def test_register_accepts_custom_name(registry):
    @registry.register("email")
    def send_email():
        pass

    assert registry.get("email") is send_email
    assert "email" in registry.list_tasks()


def test_get_raises_keyerror_for_missing_task(registry):
    with pytest.raises(KeyError):
        registry.get("does_not_exist")
