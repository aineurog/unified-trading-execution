# State store

The storage interface, its SQLite implementation, the halt state machine, and
the reconciliation helpers.

::: unified_trading_execution.state
    options:
      heading_level: 2
      members:
        - StateStore
        - SQLiteStateStore
        - HaltConfig
        - HaltStateMachine
        - ReconciliationResult
        - reconcile
