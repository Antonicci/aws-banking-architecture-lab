import json
from types import SimpleNamespace
from src.lambdas.transaction_consumer.handler import handle_batch

class Duplicate(Exception):
    pass

class Table:
    def __init__(self):
        self.items = {}
        self.meta = SimpleNamespace(client=SimpleNamespace(exceptions=SimpleNamespace(ConditionalCheckFailedException=Duplicate)))
    def put_item(self, Item, ConditionExpression, ExpressionAttributeNames):
        assert ConditionExpression == 'attribute_not_exists(#ref)'
        assert ExpressionAttributeNames == {'#ref': 'reference'}
        if Item["reference"] in self.items:
            raise Duplicate()
        self.items[Item["reference"]] = Item

def record(id, reference, fail=False):
    return {"messageId":id,"body":json.dumps({"reference":reference,"simulateFailure":fail})}

def test_duplicate_and_partial_failure():
    table = Table()
    result = handle_batch({"Records":[record("1","a"),record("2","a"),record("3","b",True)]},table)
    assert len(table.items) == 1
    assert result == {"batchItemFailures":[{"itemIdentifier":"3"}]}
