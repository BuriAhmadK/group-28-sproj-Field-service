import pytest
from infrastructure.provision_topics import TopicSettings, settings


def test_topic_settings_require_two_copies():
    configured = settings()
    assert configured.partitions == 3
    assert configured.replication_factor == 2
    assert configured.min_insync_replicas == 2
    assert configured.topic_config()['retention.ms'] == '604800000'


@pytest.mark.parametrize('changes', [dict(replication_factor=0), dict(min_insync_replicas=3),
                                    dict(partitions=0), dict(cleanup_policy='compact')])
def test_inconsistent_topic_settings_fail(changes):
    with pytest.raises(ValueError):
        TopicSettings.model_validate(dict(settings().model_dump(), **changes))
