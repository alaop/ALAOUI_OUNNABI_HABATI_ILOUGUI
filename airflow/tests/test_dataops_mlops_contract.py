"""Tests ciblés du contrat partagé."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pytest
from airflow.exceptions import AirflowException
from airflow.exceptions import AirflowException
from airflow.exceptions import AirflowException
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'dags'))
from dataops_mlops_contract import database_fingerprint, parse_contract_timestamp, validate_kafka_observation

@pytest.fixture
def config():
    return dict(POSTGRES_HOST='127.0.0.1', POSTGRES_PORT='5432', POSTGRES_DB='air_quality', POSTGRES_USER='aq_user', POSTGRES_PASSWORD='test-only')

@pytest.fixture
def observation():
    return dict(group_id='phase1-consumer', topic='raw_data', partition_count=3, total_lag=0, observed_at=datetime.now(timezone.utc).isoformat(), partitions=[dict(partition=i,end_offset=100,committed_offset=100,lag=0) for i in range(3)])

def test_fingerprint(config):
    value=database_fingerprint(config)
    assert len(value)==64 and database_fingerprint(config)==value
    config['POSTGRES_PASSWORD']='other-test-value'
    assert database_fingerprint(config)==value
    config['POSTGRES_HOST']='localhost'
    assert database_fingerprint(config)==value

@pytest.mark.parametrize('key,value',[('POSTGRES_HOST','postgres'),('POSTGRES_PORT','5433'),('POSTGRES_DB','other'),('POSTGRES_USER','other')])
def test_fingerprint_changes(config,key,value):
    before=database_fingerprint(config)
    config[key]=value
    assert database_fingerprint(config)!=before

def test_timestamp():
    assert parse_contract_timestamp('2026-12-10T13:00:00+01:00')==datetime(2026,12,10,12,tzinfo=timezone.utc)

def test_valid_observation(observation):
    validate_kafka_observation(observation,require_fresh=True)

@pytest.mark.parametrize('key,value',[('total_lag',1),('partition_count',4),('group_id','unknown'),('topic','unknown')])
def test_invalid_observation(observation,key,value):
    observation[key]=value
    with pytest.raises(AirflowException):
        validate_kafka_observation(observation)

def test_expired(observation):
    observation['observed_at']=(datetime.now(timezone.utc)-timedelta(minutes=5)).isoformat()
    with pytest.raises(AirflowException):
        validate_kafka_observation(observation,require_fresh=True)

def test_duplicate(observation):
    observation['partitions'][1]['partition']=0
    with pytest.raises(AirflowException):
        validate_kafka_observation(observation)

def test_unprocessed(observation):
    observation['partitions'][0]['committed_offset']=99
    with pytest.raises(AirflowException):
        validate_kafka_observation(observation)
