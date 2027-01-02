import os
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch

from raven_humor import build_source


def page(**body):
    result = Mock(status_code=200)
    result.json.return_value = body
    return result


@patch.dict(os.environ, {"TWEET_SOURCE": "blipbird", "BLIPBIRD_API_KEY": "new", "TWITTERAPI_IO_KEY": "old"})
class SourceTests(unittest.TestCase):
    def test_posts_and_profiles_share_only_the_selected_key(self):
        source = build_source({})
        self.addCleanup(source.session.close)
        get = Mock(side_effect=[
            page(tweets=[{"id": "1", "author": {"userName": "demo"},
                          "createdAt": "Wed Oct 10 20:19:24 +0000 2018"}],
                 has_next_page=True, next_cursor="next"),
            page(tweets=[]),
            page(users=[{"screen_name": "demo", "id_str": "42"}]),
        ])
        source.session.get = get
        posts = list(source.search("topic", since=datetime.now(timezone.utc), query_type="Latest", max_pages=2))
        self.assertEqual([p.id for p in posts], ["1"])
        users = list(source.search_users("demo", max_pages=1))
        self.assertEqual([u.username for u in users], ["demo"])
        self.assertEqual(source.session.headers["X-API-Key"], "new")
        self.assertEqual(get.call_args_list[1].kwargs["params"]["cursor"], "next")
        for call in get.call_args_list:
            self.assertTrue(call.args[0].startswith("https://api.blipbird.com/twitter/"))
            self.assertFalse(call.kwargs["allow_redirects"])

    def test_no_key_reuse_in_either_direction(self):
        os.environ["BLIPBIRD_API_KEY"] = " "
        with self.assertRaisesRegex(SystemExit, "BLIPBIRD_API_KEY"):
            build_source({})
        os.environ.pop("TWEET_SOURCE")
        os.environ["BLIPBIRD_API_KEY"] = "new"
        source = build_source({})
        self.addCleanup(source.session.close)
        self.assertEqual(source.session.headers["X-API-Key"], "old")
        self.assertEqual(source.BASE, "https://api.twitterapi.io")

    def test_provider_failure_is_not_an_empty_result(self):
        source = build_source({})
        self.addCleanup(source.session.close)
        source.session.get = Mock(return_value=page(status="error", users=[]))
        with self.assertRaises(RuntimeError):
            list(source.search_users("demo", max_pages=1))
