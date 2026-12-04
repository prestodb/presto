============
CREATE TABLE
============

Synopsis
--------

.. code-block:: none

    CREATE TABLE [ IF NOT EXISTS ]
    table_name (
      { column_name data_type [NOT NULL] [ COMMENT comment ] [[GENERATED ALWAYS] AS expression [VIRTUAL | PERSISTENT]] [ WITH ( property_name = expression [, ...] ) ]
      | LIKE existing_table_name [ { INCLUDING | EXCLUDING } PROPERTIES ]
      | [ CONSTRAINT constraint_name ] { PRIMARY KEY | UNIQUE } ( { column_name [, ...] } ) [ { ENABLED | DISABLED } ] [ [ NOT ] RELY ] [ [ NOT ] ENFORCED ] }
      [, ...]
    )
    [ COMMENT table_comment ]
    [ WITH ( property_name = expression [, ...] ) ]


Description
-----------

Create a new, empty table with the specified columns.
Use :doc:`create-table-as` to create a table with data.

The optional ``IF NOT EXISTS`` clause causes the error to be
suppressed if the table already exists.

The optional ``WITH`` clause can be used to set properties
on the newly created table or on single columns.  To list all available table
properties, run the following query::

    SELECT * FROM system.metadata.table_properties

To list all available column properties, run the following query::

    SELECT * FROM system.metadata.column_properties

The ``LIKE`` clause can be used to include all the column definitions from
an existing table in the new table. Multiple ``LIKE`` clauses may be
specified, which allows copying the columns from multiple tables.

If ``INCLUDING PROPERTIES`` is specified, all of the table properties are
copied to the new table. If the ``WITH`` clause specifies the same property
name as one of the copied properties, the value from the ``WITH`` clause
will be used. The default behavior is ``EXCLUDING PROPERTIES``. The
``INCLUDING PROPERTIES`` option maybe specified for at most one table.

A column defined with ``AS expression`` is a derived column, i.e. its value in
each row is meant to be the result of ``expression`` over the other columns of
that row, that the expression refers to. Derived columns requires support from the connector.

The expression:

* must reference at least one column of the table, and cannot reference
  another derived column, hidden columns, or the column itself.
* must be deterministic, so it cannot use functions such as ``random()``, ``now()``,
  ``current_timestamp``, or ``current_user``, nor the functions that take lambda such as ``transform()``.
  Presto defines certain functions as deterministic because their value do not change during a
  timeframe of a particular query, however their values change across the query boundary. The list of functions
  such as above is not exhaustive and our attempts to restrict them in queries may also be not complete.
  However, they should be avoided in a derived column expression.
* cannot contain aggregations, window functions, subqueries or parameters
* must have a type that can be inserted into the column, following the rules as :doc:`insert`

``VIRTUAL`` derived columns are not supported yet.

Examples
--------

Create a new table ``orders``::

    CREATE TABLE orders (
      orderkey bigint,
      orderstatus varchar,
      totalprice double,
      orderdate date
    )
    WITH (format = 'ORC')

Create the table ``orders`` if it does not already exist, adding a table comment,
a column comment, a not null constraint on column ``orderstatus``, and a primary
key constraint on column ``orderkey``::

    CREATE TABLE IF NOT EXISTS orders (
      orderkey bigint,
      orderstatus varchar NOT NULL,
      totalprice double COMMENT 'Price in cents.',
      orderdate date,
      PRIMARY KEY (orderkey)
    )
    COMMENT 'A table to keep track of orders.'

Create the table ``customers`` with a derived column ``email_lower`` that holds the lowercase from of ``email``::

    CREATE TABLE customers (
        custkey bigint,
        email varchar,
        email_lower varchar AS lower(email)
    )

Create the table ``bigger_orders`` using the columns from ``orders``
plus additional columns at the start and end::

    CREATE TABLE bigger_orders (
      another_orderkey bigint,
      LIKE orders,
      another_orderdate date
    )

See Also
--------

:doc:`alter-table`, :doc:`drop-table`, :doc:`create-table-as`, :doc:`show-create-table`
