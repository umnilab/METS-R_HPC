"""Transit demand sent to METS-R, without a simulator."""
import unittest
from unittest.mock import Mock

from utils.transit import TransitService


class DemandTests(unittest.TestCase):
    def service(self):
        service = TransitService.__new__(TransitService)
        service.client = Mock()
        numbers = iter(range(100))
        for method in (service.client.add_taxi_requests, service.client.add_bus_requests):
            method.side_effect = lambda *args, **kwargs: {
                "status": "ok", "data": [{"status": "ok", "requestId": next(numbers)}]}
        service.stops = [{"id": "s1", "zone_id": 11}, {"id": "s2", "zone_id": 12}]
        service.demand, service.step_size = {"max_wait_seconds": 60}, 0.5
        service._request_modes = {}
        service.generated_passengers = service.generated_requests = 0
        return service

    def test_large_taxi_groups_are_split_into_parties_which_fit_a_taxi(self):
        for passengers, parties in ((1, [1]), (4, [4]), (5, [4, 1]), (12, [4, 4, 4])):
            with self.subTest(passengers=passengers):
                service = self.service()
                service._inject(dict(origin="s1", destination="s2", passengers=passengers, mode="taxi"))
                calls = service.client.add_taxi_requests.call_args_list
                self.assertEqual([call.args for call in calls], [(11, 12, size) for size in parties])
                self.assertEqual({call.kwargs["max_waiting_time"] for call in calls}, {120})
                self.assertEqual(service.generated_passengers, passengers)
                self.assertEqual(service.generated_requests, len(parties))
                self.assertEqual(set(service._request_modes.values()), {"taxi"})
                self.assertEqual(len(service._request_modes), len(parties))

    def test_bus_groups_stay_together(self):
        service = self.service()
        service._inject(dict(origin="s1", destination="s2", passengers=9, mode="bus"))
        service.client.add_bus_requests.assert_called_once_with(11, 12, 9, max_waiting_time=120)
        self.assertEqual(service.generated_requests, 1)


if __name__ == "__main__":
    unittest.main()
