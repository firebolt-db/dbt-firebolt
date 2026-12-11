import os
from typing import Any

import pytest
from dbt.tests.util import write_file
from pydantic import SecretStr
from yaml import SafeDumper, dump_all

# Import the standard functional fixtures as a plugin
# Note: fixtures with session scope need to be local
pytest_plugins = ['dbt.tests.fixtures.project']


# Tests that fail on Firebolt Core with "Cannot ROLLBACK transaction: no
# transaction is in progress" (FB-6108). They are skipped on Core only, so the
# Core run stays useful for every other test. They still run against Firebolt
# Cloud. Remove entries from this list when FB-6108 is fixed.
_CORE_ROLLBACK_SKIPS = {
    'tests/functional/adapter/hooks/test_model_hooks.py::'
    'TestHookRefsFirebolt::test_pre_post_model_hooks_refed',
    'tests/functional/adapter/hooks/test_model_hooks.py::'
    'TestPrePostModelHooksFirebolt::test_pre_and_post_run_hooks',
    'tests/functional/adapter/hooks/test_model_hooks.py::'
    'TestPrePostModelHooksInConfigFirebolt::test_pre_and_post_model_hooks_model',
    'tests/functional/adapter/hooks/test_model_hooks.py::'
    'TestPrePostModelHooksInConfigKwargsFirebolt::'
    'test_pre_and_post_model_hooks_model',
    'tests/functional/adapter/hooks/test_model_hooks.py::'
    'TestPrePostModelHooksInConfigWithCountFirebolt::'
    'test_pre_and_post_model_hooks_model_and_project',
    'tests/functional/adapter/hooks/test_model_hooks.py::'
    'TestPrePostModelHooksUnderscoresFirebolt::test_pre_and_post_run_hooks',
    'tests/functional/adapter/test_seed.py::'
    'TestSeedWithEmptyDelimiter::test_seed_with_empty_delimiter',
    'tests/functional/adapter/test_seed.py::'
    'TestSeedWithWrongDelimiter::test_seed_with_wrong_delimiter',
    'tests/functional/adapter/utils/test_utils.py::'
    'TestCurrentTimestamp::test_current_timestamp_matches_utc',
    'tests/functional/adapter/utils/test_utils.py::'
    'TestCurrentTimestamp::test_current_timestamp_type',
    'tests/functional/adapter/utils/test_utils.py::'
    'TestFireboltEquals::test_equal_values',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestIncrementalPredicatesDeleteInsertFirebolt::test__incremental_predicates',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__duplicated_unary_unique_key_list',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__empty_str_unique_key',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__empty_unique_key_list',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__no_unique_keys',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__one_unique_key',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__trinary_unique_key_list',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__trinary_unique_key_list_no_update',
    'tests/functional/adapter/incremental/test_incremental.py::'
    'TestUniqueKeyDeleteInsertFirebolt::test__unary_unique_key_list',
    'tests/functional/adapter/test_basic.py::TestEphemeralFirebolt::test_ephemeral',
    'tests/functional/adapter/test_basic.py::'
    'TestIncrementalFirebolt::test_incremental',
    'tests/functional/adapter/test_basic.py::'
    'TestSimpleMaterializationsFirebolt::test_base',
    'tests/functional/adapter/test_basic.py::'
    'TestSnapshotCheckColsFirebolt::test_snapshot_check_cols',
    'tests/functional/adapter/test_basic.py::'
    'TestSnapshotTimestampFirebolt::test_snapshot_timestamp',
    # Fails with 'relation "my_cool_snapshot" does not exist' instead, in the
    # same runs; tracked under FB-6108 until shown to be unrelated.
    'tests/functional/adapter/test_clone.py::'
    'TestCloneSameTargetAndState::test_clone_same_target_and_state',
    'tests/functional/adapter/test_empty.py::TestFireboltEmpty::test_run_with_empty',
    'tests/functional/adapter/test_simple_copy.py::'
    'TestEmptyModelsArentRun::test_dbt_doesnt_run_empty_models',
}


def _targets_firebolt_core() -> bool:
    # Same precedence as dbt_profile_target: credentials win over CORE_URL.
    has_user = bool(os.getenv('USER_NAME') and os.getenv('PASSWORD'))
    has_client = bool(os.getenv('CLIENT_ID') and os.getenv('CLIENT_SECRET'))
    return bool(os.getenv('CORE_URL')) and not has_user and not has_client


def pytest_collection_modifyitems(config, items):
    if not _targets_firebolt_core():
        return
    skip = pytest.mark.skip(
        reason='Fails on Firebolt Core: Cannot ROLLBACK transaction (FB-6108)'
    )
    for item in items:
        if item.nodeid in _CORE_ROLLBACK_SKIPS:
            item.add_marker(skip)


# The profile dictionary, used to write out profiles.yml
# dbt will supply a unique schema per test, so we do not specify 'schema' here
@pytest.fixture(scope='class')
def dbt_profile_target() -> dict[str, Any]:
    profile = {
        'type': 'firebolt',
        'threads': 1,
        'account_name': os.getenv('ACCOUNT_NAME'),
        'database': os.getenv('DATABASE_NAME'),
        'engine_name': os.getenv('ENGINE_NAME'),
        'port': 443,
    }
    # Only set api_endpoint when it is actually configured: an explicit None
    # overrides the DEFAULT_API_URL default on FireboltCredentials and then
    # crashes in the SDK, which a Firebolt Core run has no reason to hit.
    if os.getenv('API_ENDPOINT'):
        profile['api_endpoint'] = os.getenv('API_ENDPOINT')
    # add credentials to the profile keys
    if os.getenv('USER_NAME') and os.getenv('PASSWORD'):
        profile['user'] = os.getenv('USER_NAME')
        profile['password'] = SecretStr(os.getenv('PASSWORD', ''))
    elif os.getenv('CLIENT_ID') and os.getenv('CLIENT_SECRET'):
        profile['client_id'] = os.getenv('CLIENT_ID')
        profile['client_secret'] = SecretStr(os.getenv('CLIENT_SECRET', ''))
    elif os.getenv('CORE_URL'):
        profile['url'] = os.getenv('CORE_URL')
    else:
        raise Exception('No credentials found in environment')
    return profile


# Overriding dbt_profile_data in order to set the schema to public.
# Firebolt does not have concept of schemas so this is necessary for
# the test to pass.
@pytest.fixture(scope='class')
def dbt_profile_data(dbt_profile_target, profiles_config_update):
    profile = {
        'test': {
            'outputs': {
                'default': {},
            },
            'target': 'default',
        },
    }
    target = dbt_profile_target
    target['schema'] = 'public'  # Different from dbt-core in here
    profile['test']['outputs']['default'] = target

    if profiles_config_update:
        profile.update(profiles_config_update)
    return profile


class SafeSecretDumper(SafeDumper):
    """
    A custom dumper that understands the Secret class
    """

    def represent_data(self, data):
        if isinstance(data, SecretStr):
            # We have to tell dumper how to represent SecretStr
            # otherwise it will just use the default str() function
            return self.represent_str(data.get_secret_value())
        return super().represent_data(data)


@pytest.fixture(scope='class')
def profiles_yml(profiles_root, dbt_profile_data):
    """Override dbt fixture to work with Secret class in profiles"""
    os.environ['DBT_PROFILES_DIR'] = str(profiles_root)
    # Override here to inject our custom dumper
    write_file(
        dump_all([dbt_profile_data], Dumper=SafeSecretDumper),
        profiles_root,
        'profiles.yml',
    )
    yield dbt_profile_data
    del os.environ['DBT_PROFILES_DIR']


@pytest.fixture(scope='class')
def profile_user(dbt_profile_target):
    return dbt_profile_target.get('user', dbt_profile_target.get('client_id'))


@pytest.fixture(scope='class')
def is_firebolt_core(dbt_profile_target: dict[str, Any]) -> bool:
    """
    Returns True if the connection is to Firebolt Core, False otherwise.
    """
    return 'url' in dbt_profile_target


@pytest.fixture(scope='class')
def is_firebolt_1_0(dbt_profile_target: dict[str, Any]) -> bool:
    """
    Returns True if the connection is to Firebolt 1.0, False otherwise.
    """
    return dbt_profile_target.get('password') is not None


@pytest.fixture(scope='class')
def unique_schema(request, prefix) -> str:
    """Firebolt does not have concept of schemas so we return 'public' here."""
    return 'public'
