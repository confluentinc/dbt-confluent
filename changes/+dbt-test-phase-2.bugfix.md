Unit tests no longer need the tested model to be built: its columns now come from a dry run of the unit test's own query, never from the deployed table. Unit tests of aliased models work too.
