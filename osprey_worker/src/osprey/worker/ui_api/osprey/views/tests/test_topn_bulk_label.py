import json
from unittest.mock import Mock, patch

import pytest
from flask import Response, url_for
from flask.testing import FlaskClient
from osprey.engine.language_types.entities import EntityT
from osprey.worker.lib.osprey_shared.labels import LabelStatus
from osprey.worker.lib.singletons import ENGINE, LABELS_PROVIDER
from osprey.worker.lib.storage.bulk_label_task import BulkLabelTask
from osprey.worker.sinks.sink.bulk_label_sink import BulkLabelSink
from osprey.worker.sinks.sink.input_stream import StaticInputStream
from osprey.worker.ui_api.osprey.singletons import DRUID

ABILITY_NAMES = (
    'CAN_BULK_LABEL',
    'CAN_VIEW_EVENTS_BY_ACTION',
    'CAN_VIEW_EVENTS_BY_ENTITY',
    'CAN_MUTATE_ENTITIES',
    'CAN_MUTATE_LABELS',
)


def rules_sources(**scopes: dict) -> dict[str, str]:
    return {
        'main.sml': (
            "UserId = Entity(type='User', id='1')\nGuildId = Entity(type='Guild', id='1')\nActionName = GetActionName()"
        ),
        'config.yaml': json.dumps(
            {
                'labels': {'bulk_reviewed': {'valid_for': ['User']}},
                'acl': {
                    'users': {
                        'local-dev@localhost': {
                            'abilities': [
                                {'name': name, **scopes.get(name, {'allow_all': True})} for name in ABILITY_NAMES
                            ]
                        }
                    }
                },
            }
        ),
    }


@pytest.fixture()
def bulk_label_payload() -> dict:
    return {
        'start': '2026-11-30T13:00:00+03:00',
        'end': '2026-11-30T11:00:00Z',
        'query_filter': 'ActionName == "create_post"',
        'entity': {'id': '1', 'type': 'Guild', 'feature_filters': ['GuildId']},
        'dimension': 'UserId',
        'excluded_entities': ['bulk-test-excluded'],
        'expected_entities': 1,
        'no_limit': False,
        'label_name': 'bulk_reviewed',
        'label_status': 'ADDED',
        'label_reason': 'Reviewed matching events',
        'label_expiry': None,
    }


@pytest.mark.use_rules_sources(rules_sources())
def test_submit_and_complete_query_bulk_label(client: 'FlaskClient[Response]', bulk_label_payload: dict) -> None:
    response = client.post(url_for('events.topn_bulk_label'), json=bulk_label_payload)
    assert response.status_code == 200, response.get_data(as_text=True)
    task_id = response.json['task_id']
    history_url = url_for('bulk_history.get_bulk_label_task', task_id=task_id)
    assert client.get(history_url).json[0]['task_status'] == 'QUEUED'

    task = BulkLabelTask.claim()
    assert task is not None
    assert task.id == task_id
    assert task.query['query_filter'] == bulk_label_payload['query_filter']
    assert task.query['entity'] == bulk_label_payload['entity']
    assert task.query['start'] == 1796032800
    assert task.query['end'] == 1796036400

    provider = LABELS_PROVIDER.instance()
    assert provider is not None
    sink = BulkLabelSink(
        StaticInputStream([task]), labels_provider=provider, engine=ENGINE.instance(), analytics_publisher=Mock()
    )
    druid = Mock(datasource='actions')
    druid.client._post.return_value.result_json = json.dumps(
        [
            {
                'timestamp': '2026-11-30T10:00:00Z',
                'result': [
                    {'UserId': 'bulk-test-matching', 'count': 3},
                    {'UserId': 'bulk-test-excluded', 'count': 1},
                ],
            },
        ]
    )
    with DRUID.override_instance_for_test(druid):
        sink.run()

    druid.client._post.assert_called_once()
    query = druid.client._post.call_args.args[0].query_dict
    assert query['intervals'] == '2026-11-30T10:00:00+00:00/2026-11-30T11:00:00+00:00'
    assert query['filter'] == {
        'type': 'and',
        'fields': [
            {'type': 'selector', 'dimension': 'ActionName', 'value': 'create_post'},
            {'type': 'or', 'fields': [{'type': 'selector', 'dimension': 'GuildId', 'value': '1'}]},
        ],
    }
    assert query['dimension'] == 'UserId'
    assert query['threshold'] == 100_000

    history = client.get(history_url).json[0]
    assert history['task_status'] == 'COMPLETE'
    assert history['entities_labeled'] == 1
    assert history['label_status'] == 'ADDED'
    assert history['initiated_by'] == 'local-dev@localhost'
    assert client.get(url_for('bulk_history.get_last_n_bulk_label_task')).json[0] == history
    saved_task = BulkLabelTask.get_one(task_id)
    assert saved_task is not None
    assert saved_task.get_selected_entity_ids() == ['bulk-test-matching']

    matching = provider.get_from_service(EntityT(type='User', id='bulk-test-matching'))
    excluded = provider.get_from_service(EntityT(type='User', id='bulk-test-excluded'))
    assert matching.labels['bulk_reviewed'].status == LabelStatus.ADDED
    assert 'bulk_reviewed' not in excluded.labels


@pytest.mark.use_rules_sources(rules_sources())
@pytest.mark.parametrize(
    ('overrides', 'status_code'),
    [
        ({'no_limit': True}, 401),
        ({'label_status': 'NOT_A_STATUS'}, 400),
        ({'label_reason': '  '}, 400),
        ({'expected_entities': 100_001}, 400),
        ({'expected_entities': 0}, 400),
        ({'end': '2026-11-30T09:00:00Z'}, 400),
        ({'dimension': 'ActionName'}, 400),
        ({'label_name': 'unknown_label'}, 400),
    ],
)
def test_invalid_query_bulk_label_is_not_queued(
    client: 'FlaskClient[Response]', bulk_label_payload: dict, overrides: dict, status_code: int
) -> None:
    response = client.post(url_for('events.topn_bulk_label'), json={**bulk_label_payload, **overrides})
    assert response.status_code == status_code, response.get_data(as_text=True)
    assert BulkLabelTask.get_last_n(1) == []


@pytest.mark.parametrize(
    'restriction',
    [
        pytest.param(
            'action',
            marks=pytest.mark.use_rules_sources(
                rules_sources(CAN_VIEW_EVENTS_BY_ACTION={'allow_specific': ['permitted_action']})
            ),
        ),
        pytest.param(
            'entity',
            marks=pytest.mark.use_rules_sources(
                rules_sources(CAN_MUTATE_ENTITIES={'allow_specific': [{'type': 'User', 'id': '1'}]})
            ),
        ),
        pytest.param(
            'label',
            marks=pytest.mark.use_rules_sources(rules_sources(CAN_MUTATE_LABELS={'allow_specific': ['other_label']})),
        ),
    ],
)
def test_restricted_query_bulk_label_is_not_queued(
    client: 'FlaskClient[Response]', bulk_label_payload: dict, restriction: str
) -> None:
    response = client.post(url_for('events.topn_bulk_label'), json=bulk_label_payload)
    expected = 'modify this label' if restriction == 'label' else 'require unrestricted event access'
    assert response.status_code == 401
    assert expected in response.get_data(as_text=True)
    assert BulkLabelTask.get_last_n(1) == []


@pytest.mark.use_rules_sources(rules_sources())
def test_missing_labels_provider_prevents_queuing(client: 'FlaskClient[Response]', bulk_label_payload: dict) -> None:
    with patch.object(LABELS_PROVIDER, 'instance', return_value=None):
        response = client.post(url_for('events.topn_bulk_label'), json=bulk_label_payload)
    assert response.status_code == 503
    assert BulkLabelTask.get_last_n(1) == []
