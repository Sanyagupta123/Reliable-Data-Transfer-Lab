import unittest
from server import simulate, segment

class SimulationTests(unittest.TestCase):
    def base(self, protocol, **extra):
        return simulate({"protocol":protocol,"message":"Network lab","packetSize":3,"windowSize":3,"sequenceSpace":8,"timeout":8,"delay":2,"loss":0,"ackLoss":0,"corruption":0,"seed":7,**extra})

    def test_protocols_deliver_exact_message(self):
        for protocol in ("Stop-and-Wait","Go-Back-N","Selective Repeat"):
            with self.subTest(protocol=protocol):
                got=self.base(protocol)
                self.assertTrue(got["metrics"]["complete"])
                self.assertEqual(got["message"],got["reassembled"])

    def test_utf8_segmentation_never_breaks_characters(self):
        payloads=segment("aé🙂z",2)
        self.assertEqual("aé🙂z","".join(payloads))
        self.assertTrue(all(len(p.encode())<=4 for p in payloads))

    def test_loss_recovers_deterministically(self):
        cfg={"protocol":"Selective Repeat","message":"hello reliable world","packetSize":4,"windowSize":3,"sequenceSpace":8,"timeout":10,"delay":2,"loss":25,"ackLoss":15,"corruption":8,"seed":19}
        one,two=simulate(cfg),simulate(cfg)
        self.assertEqual(one,two)
        self.assertTrue(one["metrics"]["complete"])
        self.assertGreater(one["metrics"]["transmissions"],one["metrics"]["originalPackets"])

    def test_sequence_space_window_rules(self):
        with self.assertRaises(ValueError): simulate({"protocol":"Go-Back-N","message":"x","packetSize":1,"windowSize":8,"sequenceSpace":8})
        with self.assertRaises(ValueError): simulate({"protocol":"Selective Repeat","message":"x","packetSize":1,"windowSize":5,"sequenceSpace":8})

if __name__=="__main__": unittest.main()
