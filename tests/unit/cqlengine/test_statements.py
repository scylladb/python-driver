import unittest

from cassandra.cqlengine import columns
from cassandra.cqlengine.statements import UpdateStatement


class MapUpdateStatementTest(unittest.TestCase):

    def setUp(self):
        self.column = columns.Map(columns.Text, columns.Integer, db_field='m')
        self.column.set_column_name('m')

    def test_empty_update_and_remove_are_omitted(self):
        for operation in ('update', 'remove'):
            statement = UpdateStatement('table')
            statement.add_update(self.column, {}, operation=operation)

            self.assertEqual(statement.assignments, [], operation)
            self.assertEqual(statement.get_context(), {}, operation)

    def test_empty_assignment_still_clears_the_map(self):
        statement = UpdateStatement('table')
        statement.add_update(self.column, {})

        self.assertEqual(str(statement), 'UPDATE table SET "m" = %(0)s')
        self.assertEqual(statement.get_context(), {'0': {}})


class QuerySetEmptyMapConditionalTest(unittest.TestCase):
    """An omitted empty map operation must not drop its IF condition from the DELETE."""

    def _statements(self, **kwargs):
        from unittest import mock
        from cassandra.cqlengine.models import Model
        from cassandra.cqlengine.statements import DeleteStatement

        class EmptyMapCondModel(Model):
            __keyspace__ = 'ks'
            __table_name__ = 'empty_map_cond'
            id = columns.Integer(primary_key=True)
            m = columns.Map(columns.Text, columns.Integer)
            text = columns.Text()

        executed = []
        qs = EmptyMapCondModel.objects(id=1).iff(m={'a': 2})
        with mock.patch.object(type(qs), '_execute', lambda self, st: executed.append(st)):
            qs.update(**kwargs)
        return executed, DeleteStatement

    def test_empty_map_update_keeps_condition_on_delete(self):
        executed, DeleteStatement = self._statements(m__update={}, text=None)
        self.assertEqual(len(executed), 1)
        self.assertIsInstance(executed[0], DeleteStatement)
        self.assertIn('IF', str(executed[0]))

    def test_empty_map_remove_keeps_condition_on_delete(self):
        executed, DeleteStatement = self._statements(m__remove=set(), text=None)
        self.assertEqual(len(executed), 1)
        self.assertIsInstance(executed[0], DeleteStatement)
        self.assertIn('IF', str(executed[0]))
