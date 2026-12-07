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
