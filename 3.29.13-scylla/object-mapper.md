# Object Mapper

cqlengine is the Cassandra CQL 3 Object Mapper packaged with this driver

#### NOTE
cqlengine is in maintenance mode: it gets bug fixes, but no new features.
For new projects, use [coodie](https://github.com/scylladb/coodie), a
Pydantic v2 based object mapper for ScyllaDB and Cassandra with sync and
asyncio APIs, built on top of this driver.

Existing cqlengine projects can follow the
[migration guide](https://scylladb.github.io/coodie/migration/from-cqlengine.html).
coodie keeps the table, type and index names cqlengine created, so no data
migration is needed. [Argus](https://github.com/scylladb/argus), ScyllaDB’s
test tracking system, moved all of its models from cqlengine to coodie this way.

Importing `cassandra.cqlengine` emits a `DeprecationWarning` with this
advice. To silence it in an existing project:

```default
import warnings
warnings.filterwarnings("ignore", category=DeprecationWarning,
                        message="cassandra.cqlengine is in maintenance mode")
```

[Jump to Getting Started](#getting-started)

## Contents

[Upgrade Guide](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/upgrade-guide.md)
: For migrating projects from legacy cqlengine, to the integrated product

[Models](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/models.md)
: Examples defining models, and mapping them to tables

[Making Queries](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/queryset.md)
: Overview of query sets and filtering

[Batch Queries](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/batches.md)
: Working with batch mutations

[Connections](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/connections.md)
: Working with multiple sessions

[API Documentation](https://python-driver.docs.scylladb.com/3.29.13-scylla/api/index.md#om-api)
: Index of API documentation

[Third party integrations](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/third-party.md)
: High-level examples in Celery and uWSGI

[Frequently Asked Questions](https://python-driver.docs.scylladb.com/3.29.13-scylla/cqlengine/faq.md)

<a id="getting-started"></a>

## Getting Started

```python
import uuid
from cassandra.cqlengine import columns
from cassandra.cqlengine import connection
from datetime import datetime
from cassandra.cqlengine.management import sync_table
from cassandra.cqlengine.models import Model

#first, define a model
class ExampleModel(Model):
    example_id      = columns.UUID(primary_key=True, default=uuid.uuid4)
    example_type    = columns.Integer(index=True)
    created_at      = columns.DateTime()
    description     = columns.Text(required=False)

#next, setup the connection to your cassandra server(s)...
# see https://python-driver.docs.scylladb.com/stable/api/cassandra/cluster.html for options
# the list of hosts will be passed to create a Cluster() instance
connection.setup(['127.0.0.1'], "cqlengine", protocol_version=3)

#...and create your CQL table
>>> sync_table(ExampleModel)

#now we can create some rows:
>>> em1 = ExampleModel.create(example_type=0, description="example1", created_at=datetime.now())
>>> em2 = ExampleModel.create(example_type=0, description="example2", created_at=datetime.now())
>>> em3 = ExampleModel.create(example_type=0, description="example3", created_at=datetime.now())
>>> em4 = ExampleModel.create(example_type=0, description="example4", created_at=datetime.now())
>>> em5 = ExampleModel.create(example_type=1, description="example5", created_at=datetime.now())
>>> em6 = ExampleModel.create(example_type=1, description="example6", created_at=datetime.now())
>>> em7 = ExampleModel.create(example_type=1, description="example7", created_at=datetime.now())
>>> em8 = ExampleModel.create(example_type=1, description="example8", created_at=datetime.now())

#and now we can run some queries against our table
>>> ExampleModel.objects.count()
8
>>> q = ExampleModel.objects(example_type=1)
>>> q.count()
4
>>> for instance in q:
>>>     print(instance.description)
example5
example6
example7
example8

#here we are applying additional filtering to an existing query
#query objects are immutable, so calling filter returns a new
#query object
>>> q2 = q.filter(example_id=em5.example_id)

>>> q2.count()
1
>>> for instance in q2:
>>>     print(instance.description)
example5
```
