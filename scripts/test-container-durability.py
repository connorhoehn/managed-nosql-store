#!/usr/bin/env python3
"""Gate a locally built MNS image through its real single-voter Raft entrypoint.

Only newly created, isolated containers/volume are touched. No host ports,
credentials or external network. This proves process/container recovery, not
multi-node availability or host power-loss tolerance.
"""
import argparse
import json
import subprocess
import time
import uuid

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('image')
args = parser.parse_args()
volume = 'mns-durability-' + uuid.uuid4().hex
container = None


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, stderr=subprocess.PIPE).strip()


def start():
    return docker('run', '-d', '--network', 'none',
                  '-v', volume + ':/var/lib/ddb',
                  '-e', 'NODE_ID=durability-probe', '-e', 'CLUSTER_NODES=',
                  '-e', 'MNS_ADMIN_TOKEN=durability-probe-token',
                  '-e', 'INSECURE_DEV_MODE=true', '-e', 'NODE_ENV=development',
                  '-e', 'ANNOUNCE_ADDRESS=127.0.0.1', args.image)


def call(action, body):
    program = (
        'const r=await fetch("http://127.0.0.1:8000",{method:"POST",'
        'headers:{"content-type":"application/x-amz-json-1.0",'
        f'"x-amz-target":"DynamoDB_20120810.{action}"}},'
        f'body:JSON.stringify({json.dumps(body)}),signal:AbortSignal.timeout(6000)}});'
        'console.log(JSON.stringify({status:r.status,body:await r.json()}));'
    )
    return json.loads(docker('exec', container, 'node', '--input-type=module', '-e', program))


def ready():
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            role = docker('exec', container, 'node', '-e',
                          "fetch('http://127.0.0.1:8000/cluster/status').then(r=>r.json()).then(s=>console.log(s.role))")
            if role == 'leader' and call('ListTables', {})['status'] == 200:
                return
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            pass
        time.sleep(.25)
    raise RuntimeError('Raft entrypoint did not become ready: ' + docker('logs', '--tail', '12', container))


def ok(action, body):
    result = call(action, body)
    assert result['status'] == 200, (action, result)
    return result['body']


def recover(replace=False):
    global container
    docker('kill', '--signal', 'KILL', container)
    if replace:
        docker('rm', container)
        container = start()
    else:
        docker('start', container)
    ready()


try:
    docker('volume', 'create', volume)
    container = start()
    ready()
    table = 'durability-probe'
    ok('CreateTable', {
        'TableName': table,
        'AttributeDefinitions': [{'AttributeName': 'pk', 'AttributeType': 'S'},
                                 {'AttributeName': 'sk', 'AttributeType': 'S'}],
        'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'},
                      {'AttributeName': 'sk', 'KeyType': 'RANGE'}],
        'BillingMode': 'PAY_PER_REQUEST',
    })
    key = {'pk': {'S': 'queue#probe'}, 'sk': {'S': 'msg#1'}}
    expected = {**key, 'body': {'S': 'accepted-before-kill'}, 'counter': {'N': '1'}}
    ok('PutItem', {'TableName': table, 'Item': expected})
    # Kill directly after an acknowledged write; no graceful flush.
    recover()
    assert ok('GetItem', {'TableName': table, 'Key': key, 'ConsistentRead': True})['Item'] == expected
    rejected = call('PutItem', {'TableName': table, 'Item': {**expected, 'counter': {'N': '99'}},
                               'ConditionExpression': 'attribute_not_exists(pk)'})
    assert rejected['status'] == 400 and 'ConditionalCheckFailed' in rejected['body']['__type'], rejected
    ok('UpdateItem', {'TableName': table, 'Key': key,
                      'UpdateExpression': 'SET #c = :next', 'ConditionExpression': '#c = :previous',
                      'ExpressionAttributeNames': {'#c': 'counter'},
                      'ExpressionAttributeValues': {':next': {'N': '2'}, ':previous': {'N': '1'}}})
    expected['counter'] = {'N': '2'}
    recover(replace=True)
    result = ok('Query', {'TableName': table, 'KeyConditionExpression': 'pk = :pk',
                         'ExpressionAttributeValues': {':pk': key['pk']}, 'ConsistentRead': True})
    assert result['Items'] == [expected], result
    ok('DeleteItem', {'TableName': table, 'Key': key})
    recover(replace=True)
    assert 'Item' not in ok('GetItem', {'TableName': table, 'Key': key, 'ConsistentRead': True})
    print(json.dumps({'image': args.image,
                      'imageId': docker('image', 'inspect', '--format', '{{.Id}}', args.image),
                      'mode': 'single-voter Raft', 'acknowledgedWriteSurvivedSigkill': True,
                      'conditionalWriteRejected': True, 'updateSurvivedContainerReplacement': True,
                      'acknowledgedDeleteSurvivedReplacement': True,
                      'externalNetwork': False, 'hostPorts': False}, indent=2))
finally:
    if container:
        docker('rm', '-f', container)
    docker('volume', 'rm', volume)
