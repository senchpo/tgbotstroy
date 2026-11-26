import os
import tempfile
import unittest
from unittest.mock import patch

from delivery_queue import DeliveryQueue


class DeliveryQueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, 'events.sqlite3')

    def tearDown(self):
        self.tmp.cleanup()

    def test_event_persists_restart_and_removes_after_success(self):
        queue = DeliveryQueue(self.path)
        queue.enqueue(-100, 7, 'Заявки', '89161234567 ремонт кухни')
        queue.enqueue(-100, 7, 'Заявки', 'duplicate')
        reopened = DeliveryQueue(self.path)
        self.assertEqual(reopened.ready(),
                         [(-100, 7, 'Заявки', '89161234567 ремонт кухни')])
        reopened.complete(-100, 7)
        self.assertEqual(DeliveryQueue(self.path).ready(), [])

    def test_failure_is_deferred_and_event_is_not_lost(self):
        queue = DeliveryQueue(self.path)
        queue.enqueue(-100, 8, 'Заявки', '89161234567 ремонт')
        with patch('delivery_queue.time.time', return_value=1000):
            queue.defer(-100, 8)
            self.assertEqual(queue.ready(), [])
        with patch('delivery_queue.time.time', return_value=1011):
            self.assertEqual(len(queue.ready()), 1)
        with patch('delivery_queue.time.time', return_value=1011):
            queue.defer(-100, 8)
        with patch('delivery_queue.time.time', return_value=1030):
            self.assertEqual(queue.ready(), [])
        with patch('delivery_queue.time.time', return_value=1032):
            self.assertEqual(len(queue.ready()), 1)

    def test_three_failures_trigger_durable_admin_alert(self):
        queue = DeliveryQueue(self.path)
        queue.enqueue(-100, 99, 'Партнёр', '89161234567 ремонт')
        for moment in (1000, 1011, 1032):
            with patch('delivery_queue.time.time', return_value=moment):
                queue.defer(-100, 99)
        reopened = DeliveryQueue(self.path)
        alert, = reopened.retry_alerts_to_notify()
        self.assertEqual(alert[:2], (-100, 99))
        self.assertEqual(alert[4], 3)
        reopened.retry_alert_failed(-100, 99)
        self.assertEqual(reopened.retry_alerts_to_notify(), [])
        with patch('delivery_queue.time.time', return_value=10**15):
            self.assertEqual(len(reopened.retry_alerts_to_notify()), 1)
            reopened.retry_alert_notified(-100, 99)
        self.assertEqual(DeliveryQueue(self.path).retry_alerts_to_notify(), [])
        reopened.complete(-100, 99)
        self.assertEqual(DeliveryQueue(self.path).retry_alerts_to_notify(), [])

    def test_phone_precheck_is_durable_and_can_be_cancelled(self):
        queue = DeliveryQueue(self.path)
        self.assertFalse(queue.phone_prechecked('tg_case_1'))
        queue.mark_phone_prechecked('tg_case_1')
        queue.mark_phone_prechecked('tg_case_1')
        reopened = DeliveryQueue(self.path)
        self.assertTrue(reopened.phone_prechecked('tg_case_1'))
        self.assertFalse(reopened.phone_prechecked('tg_case_2'))
        reopened.clear_phone_precheck('tg_case_1')
        self.assertFalse(DeliveryQueue(self.path).phone_prechecked('tg_case_1'))

    def test_intake_audit_persists_and_tracks_reasons_for_non_delivery(self):
        queue = DeliveryQueue(self.path)
        queue.record_intake(-100, 1, 'Виктор', '89161234567 не дозвонился',
                            'status_update', 'known_status_phrase', 5, 'skipped')
        queue.record_intake(-100, 2, 'Виктор', '89161234568 Иван ремонт',
                            'new_request', 'phone_and_work_intent', 97, 'queued')
        queue.set_intake_state(-100, 2, 'duplicate')
        reopened = DeliveryQueue(self.path)
        self.assertEqual(reopened.intake_summary(), {'skipped': 1, 'duplicate': 1})
        self.assertEqual(reopened.recent_intake()[0][5], 'duplicate')
        reopened.record_intake(-100, 1, 'Виктор', '89161234567 Мария, ремонт',
                               'new_request', 'phone_and_work_intent', 97, 'queued')
        self.assertEqual(reopened.intake_summary(), {'queued': 1, 'duplicate': 1})

    def test_stress_2000_events_reopen_and_replay(self):
        queue = DeliveryQueue(self.path)
        for i in range(2000):
            queue.enqueue(-100, i, 'Партнёр', f'89{i:09d}')
        reopened = DeliveryQueue(self.path)
        count = 0
        while batch := reopened.ready(limit=137):
            for chat_id, message_id, _, _ in batch:
                reopened.complete(chat_id, message_id)
                count += 1
        self.assertEqual(count, 2000)
        self.assertEqual(DeliveryQueue(self.path).ready(), [])

    def test_review_is_durable_deduplicated_and_approved_atomically(self):
        queue = DeliveryQueue(self.path)
        review_id = queue.add_review(-100, 12, 'Партнёр',
                                     'Анна +79161234567, Москва, консультация')
        self.assertEqual(queue.add_review(-100, 12, 'Партнёр', 'изменённый текст'),
                         review_id)
        reopened = DeliveryQueue(self.path)
        self.assertEqual(len(reopened.reviews_to_notify()), 1)
        accepted, row = reopened.decide_review(review_id, True, 123)
        self.assertTrue(accepted)
        self.assertIn('Анна', row[3])
        self.assertEqual(reopened.ready(), [
            (-100, 12, 'Партнёр', 'Анна +79161234567, Москва, консультация')
        ])
        self.assertFalse(reopened.decide_review(review_id, False, 123)[0])
        reopened.complete(-100, 12)
        self.assertEqual(DeliveryQueue(self.path).ready(), [])
        self.assertEqual(reopened.reviews_to_notify(), [])

    def test_rejected_review_does_not_queue_crm_request(self):
        queue = DeliveryQueue(self.path)
        review_id = queue.add_review(-100, 13, 'Партнёр', 'Ирина +79161234567')
        self.assertTrue(queue.decide_review(review_id, False, 123)[0])
        self.assertEqual(DeliveryQueue(self.path).ready(), [])
        self.assertFalse(queue.decide_review(review_id, True, 123)[0])

    def test_failed_admin_notification_is_retried_not_forgotten(self):
        queue = DeliveryQueue(self.path)
        review_id = queue.add_review(-100, 14, 'Партнёр', 'Москва, телефон +79161234567')
        with patch('delivery_queue.time.time', return_value=1000):
            queue.review_notify_failed(review_id)
            self.assertEqual(queue.reviews_to_notify(), [])
        with patch('delivery_queue.time.time', return_value=1011):
            self.assertEqual(len(DeliveryQueue(self.path).reviews_to_notify()), 1)
            queue.review_notified(review_id)
            self.assertEqual(queue.reviews_to_notify(), [])

    def test_stress_1000_reviews_survive_restart_and_exactly_one_decision(self):
        queue = DeliveryQueue(self.path)
        for i in range(1000):
            queue.add_review(-100, i + 10000, 'Партнёр',
                             f'Мария +79161234567, консультация {i}')
        reopened = DeliveryQueue(self.path)
        self.assertEqual(len(reopened.reviews_to_notify(limit=1001)), 1000)
        for review_id in range(1, 1001):
            approved = review_id % 2 == 0
            self.assertTrue(reopened.decide_review(review_id, approved, 123)[0])
            self.assertFalse(reopened.decide_review(review_id, not approved, 123)[0])
        self.assertEqual(len(DeliveryQueue(self.path).ready(limit=1000)), 500)
        self.assertEqual(DeliveryQueue(self.path).reviews_to_notify(limit=1001), [])


if __name__ == '__main__':
    unittest.main()
