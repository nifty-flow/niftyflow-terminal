"""Validate diagnostic hooks without starting traffic or acquisition."""
import ast
import inspect
import textwrap
import time

import pytest

from tools.ops.ipc_initial_burst_diagnostic import Trace, install, ipc


def test_hooks_install_and_restore_without_transport(monkeypatch):
    original = (ipc.Queue, ipc.Publisher._send, ipc.Subscriber.run, ipc.receive)
    with monkeypatch.context() as patch:
        install(patch, Trace())
        assert (ipc.Queue, ipc.Publisher._send, ipc.Subscriber.run, ipc.receive) != original
    assert (ipc.Queue, ipc.Publisher._send, ipc.Subscriber.run, ipc.receive) == original


@pytest.mark.parametrize('function,expression', [
    (ipc.Publisher._send, "sock.sendall(b''.join((part[0] for part in parts)))"),
    (ipc.Subscriber.run, 'self.sock.connect(self.path)'),
])
def test_ast_only_inserts_timing_calls(monkeypatch, function, expression):
    from tools.ops import ipc_initial_burst_diagnostic as diagnostic
    original_compile = compile
    captured = []
    def capture(tree, *args, **kwargs):
        if isinstance(tree, ast.Module): captured.append(tree)
        return original_compile(tree, *args, **kwargs)
    monkeypatch.setattr(diagnostic, 'compile', capture, raising=False)
    diagnostic.instrument_call(function, expression, 'test', Trace())
    class RemoveHooks(ast.NodeTransformer):
        def visit_Expr(self, node):
            return None if ast.unparse(node.value).startswith('_trace.emit(') else node
    expected = ast.parse(textwrap.dedent(inspect.getsource(function)))
    assert ast.dump(RemoveHooks().visit(captured[-1])) == ast.dump(expected)


def test_trace_cap_and_metadata_do_not_retain_payloads():
    trace = Trace(); trace.active = True; trace.start = time.monotonic_ns()
    trace.records = [None] * 100_000
    trace.emit('test', critical=True)
    assert trace.capped and len(trace.records) == 100_000
    meta = trace.meta(dict(sequence=1, stream='depth', payload={'price': 123}))
    assert 'payload' not in meta and 'price' not in meta
