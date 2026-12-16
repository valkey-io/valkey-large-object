"""The `Ucx` fabric provider: session and key registration commands, and one real transfer.

These tests need a module built with `--features ucx` and are skipped otherwise. The transfer
test also needs the harness client, a small UCX program that plays the RDMA peer:

    gcc -O2 -o tests/build/ucx_client tests/harness/ucx_client.c -lhiredis -lucp -lucs
    UCX_CLIENT_PATH=tests/build/ucx_client ./build.sh integ-test

On a host without RDMA hardware UCX carries the transfer over shared memory or TCP.
"""
import binascii
import os
import subprocess

import pytest
from valkey import ResponseError
from valkey_largeobj_test_case import ValkeyLargeObjTestCaseBase

UCX_CLIENT = os.environ.get('UCX_CLIENT_PATH')
# Header byte 0x00 is address format v1; the rest is opaque to the module.
PLAUSIBLE_ADDRESS = '00' * 32
OBJECT_LEN = 262144


def _module_args(provider):
    return (
        f"operating-mode Dram"
        f" segment-size 1048576"
        f" max-object-size 520192"
        f" chunk-size 4096"
        f" fabric-provider {provider}"
    )


class TestLargeObjUcx(ValkeyLargeObjTestCaseBase):

    def get_module_args(self, data_dir, direct_io):
        return _module_args('Ucx')

    @pytest.fixture(autouse=True)
    def require_ucx_build(self, setup_test):
        try:
            self.server.get_new_client().execute_command('BLOB.RDMA_HELLO', 'zz')
        except ResponseError as e:
            if 'provider unavailable' in str(e):
                pytest.skip('module built without the ucx feature')

    def _worker_address(self):
        if not UCX_CLIENT:
            pytest.skip('UCX_CLIENT_PATH is not set')
        # UCX may log to stdout; the address is the last line.
        return subprocess.check_output([UCX_CLIENT, '-a'], text=True).strip().splitlines()[-1]

    def test_hello_rejects_malformed_addresses(self):
        client = self.server.get_new_client()
        self.verify_error_response(client, 'BLOB.RDMA_HELLO zz', 'invalid rdma address hex')
        for address, message in (
            ('00' * 8, 'rdma address is not a UCX worker address'),
            ('0e' * 32, 'rdma address is not a UCX worker address'),
            ('00' * 4097, 'rdma address is too long'),
        ):
            self.verify_error_response(client, f'BLOB.RDMA_HELLO {address}', message)
        # The server is still up after the refused addresses.
        assert client.ping()

    def test_register_needs_a_session(self):
        client = self.server.get_new_client()
        self.verify_error_response(
            client, 'BLOB.RDMA_REGISTER 00ff', 'no RDMA session (call BLOB.RDMA_HELLO first)')

    def test_register_and_unregister_arity(self):
        client = self.server.get_new_client()
        for command in ('BLOB.RDMA_REGISTER', 'BLOB.RDMA_REGISTER a b', 'BLOB.RDMA_UNREGISTER'):
            name = command.split()[0]
            self.verify_error_response(
                client, command, f"wrong number of arguments for '{name}' command")

    def test_hello_to_an_unreachable_peer_is_refused(self):
        """A well-formed address of a worker that no longer exists: UCX cannot reach it, the
        hello fails, no session is left behind, and the server keeps serving."""
        client = self.server.get_new_client()
        self.verify_error_response(
            client, f'BLOB.RDMA_HELLO {self._worker_address()}', 'session create')
        self.verify_error_response(
            client, 'BLOB.RDMA_REGISTER 00ff', 'no RDMA session (call BLOB.RDMA_HELLO first)')
        assert client.ping()

    def test_set_and_get_round_trip(self):
        """The harness client stores objects with BLOB.RDMA_SET, reads them back with
        BLOB.RDMA_GET and compares. With its live session it also checks that the server refuses
        a wrong CRC, an unknown rkey id, a second hello and malformed register arguments.
        Bytes that are not a packed rkey are deliberately not sent: UCX can crash on them, which
        is why docs/COMMANDS.md restricts these commands to trusted clients."""
        if not UCX_CLIENT:
            pytest.skip('UCX_CLIENT_PATH is not set')
        result = subprocess.run(
            [UCX_CLIENT, '-p', str(self.server.port), '-s', str(OBJECT_LEN), '-n', '3'],
            capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        assert 'RESULT: PASS' in result.stdout
        client = self.server.get_new_client()
        assert client.ping()
        info = client.info('largeobj_rdma')
        # Three stored objects, plus the one whose CRC was refused after its bytes moved.
        assert info['largeobj_rdma_read_bytes'] == 4 * OBJECT_LEN
        assert info['largeobj_rdma_write_bytes'] == 3 * OBJECT_LEN


class TestLargeObjUcxCommandsOnLibfabric(ValkeyLargeObjTestCaseBase):
    """The key registration commands exist only for the Ucx provider."""

    def get_module_args(self, data_dir, direct_io):
        return _module_args('Emulated') + ' fabric-interfaces lo'

    def test_register_is_refused(self):
        client = self.server.get_new_client()
        for command in ('BLOB.RDMA_REGISTER 00ff', 'BLOB.RDMA_UNREGISTER 1'):
            self.verify_error_response(
                client, command, 'BLOB.RDMA_REGISTER needs the ucx fabric provider')
