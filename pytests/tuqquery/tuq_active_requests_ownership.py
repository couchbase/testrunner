import json
import re
import threading
import time
import urllib.parse

from membase.api.exception import CBQError
from security.auditmain import audit
from security.rbac_base import RbacBase

from .tuq import QueryTests


class QueryActiveRequestsOwnershipTests(QueryTests):
    """
    MB-74936: a user with only query_select (no query_system_catalog / PRIV_SYSTEM_READ) can
    now SELECT/DELETE system:active_requests and use REST /admin/active_requests, filtered to
    their own requests only. Administrator (PRIV_SYSTEM_READ) keeps unrestricted access.
    """

    ALICE = "mb74936_alice"
    BOB = "mb74936_bob"
    PASSWORD = "password"
    # Matches the ticket's own repro: cheap to issue, expensive enough to stay active for the
    # whole test (a huge uncorrelated cross join), so cancellation -- not natural completion --
    # is what ends it.
    LONG_QUERY = "SELECT COUNT(*) FROM ARRAY_RANGE(0,40000) a, ARRAY_RANGE(0,40000) b"

    def setUp(self):
        super(QueryActiveRequestsOwnershipTests, self).setUp()
        self.log.info("==============  QueryActiveRequestsOwnershipTests setup has started ==============")
        self.n0 = self.master
        self.n1 = self.servers[1] if len(self.servers) > 1 else self.master
        self.log.info("==============  QueryActiveRequestsOwnershipTests setup has completed ==============")

    def suite_setUp(self):
        super(QueryActiveRequestsOwnershipTests, self).suite_setUp()
        self.log.info("==============  QueryActiveRequestsOwnershipTests suite_setup has started ==============")
        users = [{'id': self.ALICE, 'name': self.ALICE, 'password': self.PASSWORD},
                 {'id': self.BOB, 'name': self.BOB, 'password': self.PASSWORD}]
        RbacBase().create_user_source(users, 'builtin', self.master)
        role_list = [{'id': u['id'], 'name': u['name'],
                      'roles': 'query_select[%s]' % self.bucket_name, 'password': u['password']}
                     for u in users]
        RbacBase().add_user_role(role_list, self.rest, 'builtin')
        self.log.info("==============  QueryActiveRequestsOwnershipTests suite_setup has completed ==============")

    def suite_tearDown(self):
        self.log.info("==============  QueryActiveRequestsOwnershipTests suite_teardown has started ==============")
        for user_id in (self.ALICE, self.BOB):
            try:
                self.rest.delete_user_roles(user_id)
            except Exception as ex:
                self.log.warning("Could not delete user %s: %s" % (user_id, ex))
        super(QueryActiveRequestsOwnershipTests, self).suite_tearDown()
        self.log.info("==============  QueryActiveRequestsOwnershipTests suite_teardown has completed ==============")

    def _run_long_query(self, server, username, password, client_context_id, result_holder):
        try:
            result = self.run_cbq_query(
                query=self.LONG_QUERY, server=server, username=username, password=password,
                query_params={'client_context_id': client_context_id, 'timeout': '600s'})
            result_holder['status'] = result.get('status')
        except CBQError as ex:
            # A cancelled request may come back with errors attached, which makes
            # run_cbq_query raise; keep the server's status rather than a generic 'error'.
            match = re.search(r"'status': '(\w+)'", str(ex))
            result_holder['status'] = match.group(1) if match else 'error'
            result_holder['error'] = str(ex)
        except Exception as ex:
            result_holder['status'] = 'error'
            result_holder['error'] = str(ex)

    def _start_long_query(self, server, username, password, client_context_id):
        result_holder = {}
        th = threading.Thread(target=self._run_long_query,
                              args=(server, username, password, client_context_id, result_holder))
        th.daemon = True
        th.start()
        return th, result_holder

    def _wait_until_active(self, client_context_id, timeout=20):
        deadline = time.time() + timeout
        while time.time() < deadline:
            result = self.run_cbq_query(
                query="SELECT requestId, node FROM system:active_requests "
                      "WHERE clientContextID = '%s'" % client_context_id,
                server=self.n0)
            if result['results']:
                return result['results'][0]
            time.sleep(1)
        self.fail("MB-74936: clientContextID=%s never appeared in system:active_requests"
                  % client_context_id)

    def _is_active(self, client_context_id):
        result = self.run_cbq_query(
            query="SELECT RAW requestId FROM system:active_requests "
                  "WHERE clientContextID = '%s'" % client_context_id,
            server=self.n0)
        return bool(result['results'])

    def _audit_settings_url(self):
        return self.rest.baseUrl + "settings/audit"

    def _enable_audit_events(self, event_ids):
        """Turn audit on and remove event_ids from the disabled list (28753 is off by default).
        Returns the original settings so the caller can restore them."""
        status, content, _ = self.rest._http_request(self._audit_settings_url(), 'GET')
        self.assertTrue(status, "Could not read audit settings: %s" % content)
        original = json.loads(content)
        disabled = [e for e in original.get('disabled', []) if e not in event_ids]
        self._post_audit_settings(original, enabled='true', disabled=disabled)
        # The query service picks up audit settings asynchronously; without this wait the
        # cancel below runs while 28753 is still disabled and is never audited.
        self.sleep(10, "Waiting for query to pick up the new audit settings")
        return original

    def _post_audit_settings(self, settings, enabled, disabled):
        params = {'auditdEnabled': enabled,
                  'disabled': ','.join(str(e) for e in disabled)}
        for key in ('logPath', 'rotateInterval', 'rotateSize'):
            if key in settings:
                params[key] = settings[key]
        status, content, _ = self.rest._http_request(
            self._audit_settings_url(), 'POST', urllib.parse.urlencode(params))
        self.assertTrue(status, "Could not update audit settings: %s" % content)

    def _restore_audit_settings(self, original):
        try:
            self._post_audit_settings(original,
                                      enabled=str(original.get('auditdEnabled', False)).lower(),
                                      disabled=original.get('disabled', []))
        except Exception as ex:
            self.log.warning("Could not restore audit settings: %s" % ex)

    def _read_audit_events(self, host, event_id):
        """All events with event_id in the node's current audit.log (audit.returnEvent only gives the last)."""
        audit_obj = audit(host=host)
        audit_obj.readFile(audit_obj.pathLogFile, audit.AUDITLOGFILENAME)
        events = []
        with open(audit.DOWNLOADPATH + audit.AUDITLOGFILENAME) as f:
            for line in f:
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if event.get('id') == event_id:
                    events.append(event)
        return events

    def _wait_for_audit_events(self, host, event_id, predicate, timeout=30):
        deadline = time.time() + timeout
        matching = []
        while time.time() < deadline:
            matching = [e for e in self._read_audit_events(host, event_id) if predicate(e)]
            if matching:
                return matching
            time.sleep(3)
        return matching

    def _force_cancel(self, client_context_id):
        try:
            self.run_cbq_query(
                query="DELETE FROM system:active_requests WHERE clientContextID = '%s'" % client_context_id,
                server=self.n0)
        except Exception:
            pass

    def test_active_requests_visibility_filtered_by_owner(self):
        cid_alice_n0 = 'mb74936-vis-alice-n0'
        cid_alice_n1 = 'mb74936-vis-alice-n1'
        cid_bob_n0 = 'mb74936-vis-bob-n0'
        threads = []
        try:
            threads.append(self._start_long_query(self.n0, self.ALICE, self.PASSWORD, cid_alice_n0))
            threads.append(self._start_long_query(self.n1, self.ALICE, self.PASSWORD, cid_alice_n1))
            threads.append(self._start_long_query(self.n0, self.BOB, self.PASSWORD, cid_bob_n0))
            for cid in (cid_alice_n0, cid_alice_n1):
                self._wait_until_active(cid)
            bob_request_id = self._wait_until_active(cid_bob_n0)['requestId']

            alice_view = self.run_cbq_query(
                query="SELECT RAW clientContextID FROM system:active_requests",
                server=self.n0, username=self.ALICE, password=self.PASSWORD)
            alice_cids = set(alice_view['results'])
            self.assertIn(cid_alice_n0, alice_cids, "alice should see her own n0 request")
            self.assertIn(cid_alice_n1, alice_cids, "alice should see her own n1 request (cross-node)")
            self.assertNotIn(cid_bob_n0, alice_cids, "alice must not see bob's request")
            alice_use_keys = self.run_cbq_query(
                query='SELECT * FROM system:active_requests USE KEYS "%s"' % bob_request_id,
                server=self.n0, username=self.ALICE, password=self.PASSWORD)
            self.assertEqual(alice_use_keys['results'], [],
                             "alice must get no rows for bob's request even with USE KEYS")

            bob_view = self.run_cbq_query(
                query="SELECT RAW clientContextID FROM system:active_requests",
                server=self.n0, username=self.BOB, password=self.PASSWORD)
            bob_cids = set(bob_view['results'])
            self.assertIn(cid_bob_n0, bob_cids, "bob should see his own request")
            self.assertNotIn(cid_alice_n0, bob_cids, "bob must not see alice's n0 request")
            self.assertNotIn(cid_alice_n1, bob_cids, "bob must not see alice's n1 request")

            admin_view = self.run_cbq_query(
                query="SELECT RAW clientContextID FROM system:active_requests", server=self.n0)
            admin_cids = set(admin_view['results'])
            for cid in (cid_alice_n0, cid_alice_n1, cid_bob_n0):
                self.assertIn(cid, admin_cids, "Administrator should see every request, including %s" % cid)
        finally:
            for cid in (cid_alice_n0, cid_alice_n1, cid_bob_n0):
                self._force_cancel(cid)
            for th, _ in threads:
                th.join(timeout=60)

    def test_active_requests_cancel_filtered_by_owner(self):
        cid_bob = 'mb74936-cancel-bob-n0'
        cid_alice = 'mb74936-cancel-alice-n1'
        th_bob = th_alice = None
        try:
            th_bob, holder_bob = self._start_long_query(self.n0, self.BOB, self.PASSWORD, cid_bob)
            th_alice, holder_alice = self._start_long_query(self.n1, self.ALICE, self.PASSWORD, cid_alice)
            self._wait_until_active(cid_bob)
            self._wait_until_active(cid_alice)

            # alice "cancels" bob's request: statement succeeds, but bob's request is untouched --
            # another user's request is treated as not existing, not as a privilege error.
            alice_cancel_bob = self.run_cbq_query(
                query="DELETE FROM system:active_requests WHERE clientContextID = '%s'" % cid_bob,
                server=self.n0, username=self.ALICE, password=self.PASSWORD)
            self.assertEqual(alice_cancel_bob['status'], 'success')
            time.sleep(2)
            self.assertTrue(self._is_active(cid_bob),
                            "MB-74936: alice must not be able to cancel bob's request")

            # alice cancels her own request running on the OTHER node
            alice_cancel_self = self.run_cbq_query(
                query="DELETE FROM system:active_requests WHERE clientContextID = '%s'" % cid_alice,
                server=self.n0, username=self.ALICE, password=self.PASSWORD)
            self.assertEqual(alice_cancel_self['status'], 'success')
            th_alice.join(timeout=60)
            self.assertEqual(holder_alice.get('status'), 'stopped',
                             "alice's own cross-node request should have been cancelled")
        finally:
            self._force_cancel(cid_bob)
            self._force_cancel(cid_alice)
            if th_bob:
                th_bob.join(timeout=60)
            if th_alice:
                th_alice.join(timeout=60)

    def test_active_requests_rest_filtered_by_owner(self):
        cid_alice = 'mb74936-rest-alice-n0'
        cid_bob = 'mb74936-rest-bob-n0'
        th_alice = th_bob = None
        try:
            th_alice, holder_alice = self._start_long_query(self.n0, self.ALICE, self.PASSWORD, cid_alice)
            th_bob, holder_bob = self._start_long_query(self.n0, self.BOB, self.PASSWORD, cid_bob)
            self._wait_until_active(cid_alice)
            bob_row = self._wait_until_active(cid_bob)
            bob_request_id = bob_row['requestId']

            status, body, _ = self.rest.get_active_requests(self.n0, username=self.ALICE, password=self.PASSWORD)
            self.assertTrue(status, "GET /admin/active_requests as alice should succeed")
            seen_cids = {r.get('clientContextID') for r in (body or [])}
            self.assertIn(cid_alice, seen_cids)
            self.assertNotIn(cid_bob, seen_cids)

            # delete bob's request as alice -> not found, bob's query keeps running
            status, _, header = self.rest.delete_active_request(
                self.n0, bob_request_id, username=self.ALICE, password=self.PASSWORD)
            self.assertEqual(str(header.get('status')), '404',
                             "deleting another user's request must look like it does not exist")
            time.sleep(2)
            self.assertTrue(self._is_active(cid_bob))

            # impersonate is ignored for a non-privileged caller
            status, body, _ = self.rest.get_active_requests(
                self.n0, username=self.ALICE, password=self.PASSWORD,
                impersonate="local:%s" % self.BOB)
            self.assertTrue(status, "GET /admin/active_requests?impersonate=... as alice should succeed")
            seen_cids = {r.get('clientContextID') for r in (body or [])}
            self.assertIn(cid_alice, seen_cids)
            self.assertNotIn(cid_bob, seen_cids, "impersonate must be ignored for a non-privileged caller")

            # alice can delete her own request via REST
            alice_row = self.run_cbq_query(
                query="SELECT RAW requestId FROM system:active_requests "
                      "WHERE clientContextID = '%s'" % cid_alice,
                server=self.n0)
            alice_request_id = alice_row['results'][0]
            status, _, header = self.rest.delete_active_request(
                self.n0, alice_request_id, username=self.ALICE, password=self.PASSWORD)
            self.assertEqual(str(header.get('status')), '200')
            th_alice.join(timeout=60)
            self.assertEqual(holder_alice.get('status'), 'stopped')
        finally:
            self._force_cancel(cid_alice)
            self._force_cancel(cid_bob)
            if th_alice:
                th_alice.join(timeout=60)
            if th_bob:
                th_bob.join(timeout=60)

    def test_active_requests_admin_unrestricted(self):
        cid_bob = 'mb74936-admin-bob-n0'
        th_bob = None
        try:
            th_bob, holder_bob = self._start_long_query(self.n0, self.BOB, self.PASSWORD, cid_bob)
            self._wait_until_active(cid_bob)
            # Administrator, from the OTHER node, cancels bob's request
            admin_cancel = self.run_cbq_query(
                query="DELETE FROM system:active_requests WHERE clientContextID = '%s'" % cid_bob,
                server=self.n1)
            self.assertEqual(admin_cancel['status'], 'success')
            th_bob.join(timeout=60)
            self.assertEqual(holder_bob.get('status'), 'stopped',
                             "Administrator must still be able to cancel any user's request from any node")
        finally:
            self._force_cancel(cid_bob)
            if th_bob:
                th_bob.join(timeout=60)

    def test_active_requests_cancel_audited(self):
        cid_alice = 'mb74936-audit-alice-n0'
        cid_bob = 'mb74936-audit-bob-n0'
        th_alice = th_bob = None
        original_audit = self._enable_audit_events([28753, 28692])
        try:
            th_alice, holder_alice = self._start_long_query(self.n0, self.ALICE, self.PASSWORD, cid_alice)
            th_bob, holder_bob = self._start_long_query(self.n0, self.BOB, self.PASSWORD, cid_bob)
            alice_request_id = self._wait_until_active(cid_alice)['requestId']
            bob_request_id = self._wait_until_active(cid_bob)['requestId']

            # REST /admin/active_requests is audited as 28692 (it used to be 28691).
            # Count alice's 28692 records first, so a record from an earlier run can't satisfy the check.
            def is_alice(e):
                return (e.get('real_userid') or {}).get('user') == self.ALICE
            alice_rest_before = len([e for e in self._read_audit_events(self.n0, 28692) if is_alice(e)])
            status, _, _ = self.rest.get_active_requests(self.n0, username=self.ALICE, password=self.PASSWORD)
            self.assertTrue(status, "GET /admin/active_requests as alice should succeed")

            # alice's failed attempt on bob's request must not be audited as a cancellation
            self.run_cbq_query(
                query="DELETE FROM system:active_requests WHERE clientContextID = '%s'" % cid_bob,
                server=self.n0, username=self.ALICE, password=self.PASSWORD)

            # alice's successful cancel of her own request must be audited (28753)
            alice_cancel = self.run_cbq_query(
                query="DELETE FROM system:active_requests WHERE clientContextID = '%s'" % cid_alice,
                server=self.n0, username=self.ALICE, password=self.PASSWORD)
            self.assertEqual(alice_cancel['status'], 'success')
            th_alice.join(timeout=60)
            self.assertEqual(holder_alice.get('status'), 'stopped')

            alice_cancels = self._wait_for_audit_events(
                self.n0, 28753, lambda e: alice_request_id in json.dumps(e))
            if len(alice_cancels) != 1:
                all_cancels = self._read_audit_events(self.n0, 28753)
                self.log.error("No single 28753 record for alice's request %s. 28753 records in "
                               "audit.log on %s: %d, last 3: %s"
                               % (alice_request_id, self.n0.ip, len(all_cancels), all_cancels[-3:]))
            self.assertEqual(len(alice_cancels), 1,
                             "MB-74936: expected exactly one 28753 record for alice's cancel, got %s"
                             % alice_cancels)
            record = alice_cancels[0]
            self.log.info("28753 record for alice's cancel: %s" % record)
            self.assertEqual(record.get('real_userid'), {'domain': 'local', 'user': self.ALICE},
                             "28753 must record the user who cancelled")
            self.assertEqual(record.get('cancelledRequestId'), alice_request_id,
                             "28753 must record which request was cancelled")
            self.assertTrue(record.get('node'), "28753 must record the node the request ran on")

            bob_cancels = [e for e in self._read_audit_events(self.n0, 28753)
                           if bob_request_id in json.dumps(e)]
            self.assertEqual(bob_cancels, [],
                             "MB-74936: alice's failed attempt on bob's request must not be audited")
            self.assertTrue(self._is_active(cid_bob), "bob's request must still be running")

            deadline = time.time() + 30
            alice_rest_after = alice_rest_before
            while time.time() < deadline:
                alice_rest_after = len([e for e in self._read_audit_events(self.n0, 28692) if is_alice(e)])
                if alice_rest_after > alice_rest_before:
                    break
                time.sleep(3)
            self.assertGreater(alice_rest_after, alice_rest_before,
                               "MB-74936: GET /admin/active_requests as alice should add a 28692 record "
                               "(before: %d, after: %d)" % (alice_rest_before, alice_rest_after))

            # alice's 28753 record against the node's event descriptor: every mandatory field
            # present (values are asserted above). auditmain.validateEvents() is not used because
            # its value check needs an expected value for every field, incl. userAgent.
            audit_obj = audit(eventID=28753, host=self.n0)
            default_fields, mandatory, mandatory_sec, optional, optional_sec = \
                audit_obj.returnFieldsDef(audit_obj.eventDef, 28753)
            field_ok = audit_obj.validateFieldActualLog(
                record, 28753, 'ns_server', audit_obj.defaultFields, mandatory, mandatory_sec,
                optional, optional_sec, audit_obj.method, n1ql_audit=True)
            self.assertTrue(field_ok, "MB-74936: 28753 audit record missing descriptor fields")
            self.assertEqual(record.get('name'), default_fields.get('name'),
                             "28753 record name does not match its descriptor")
        finally:
            self._force_cancel(cid_alice)
            self._force_cancel(cid_bob)
            if th_alice:
                th_alice.join(timeout=60)
            if th_bob:
                th_bob.join(timeout=60)
            self._restore_audit_settings(original_audit)
