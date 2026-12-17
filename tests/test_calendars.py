import json
from datetime import date, datetime, timedelta
from pathlib import Path
import os
import tempfile
import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup
from icalendar import Calendar, Event
import generate_cobh_events as events
import generate_hardened as hard


def item(title, dates, city='', slug='event'):
    return {'t': title, 'u': 'https://incobh.com/events/' + slug + '/',
            'v': 'A venue', 'vc': city, 'd': dates, 'tg': ['music'], 'cm': 'Live Music'}


def calendar(events_count=1):
    cal = Calendar(); cal.add('version', '2.0'); cal.add('prodid', '-//Test//EN')
    for i in range(events_count):
        start = datetime.now(hard.cruises.TZ).date() + timedelta(days=i+1)
        component = Event(); component.add('uid', str(i)); component.add('summary', str(i))
        component.add('dtstart', start); component.add('dtend', start+timedelta(days=1))
        cal.add_component(component)
    return cal


class ListingTests(unittest.TestCase):
    def test_extract_embedded_json_without_running_javascript(self):
        data = {'items': [item('Music', [['2027-01-01T22:00','2027-01-02T00:00',0]])]}
        soup = BeautifulSoup('<script id="incobh-evl-js">var C = '+json.dumps(data)+'; alert(42)</script>', 'html.parser')
        self.assertEqual(events._embedded_listing(soup), data['items'])

    def test_recurring_overnight_and_all_day_occurrences(self):
        rows = events._parse_embedded_items([
            item('Music', [['2027-01-01T22:00','2027-01-02T00:00',0], ['2027-01-08T22:00','2027-01-09T00:00',0]]),
            item('Festival', [['2027-01-01T00:00','2027-01-02T23:59',1]], slug='festival'),
            item('Out of town', [['2027-01-02T10:00','2027-01-02T12:00',0]], city='Cork City'),
        ], today=date(2027,1,1))
        self.assertEqual(len(rows), 3)
        festival = next(r for r in rows if r['title']=='Festival')
        self.assertEqual((festival['start'],festival['end']), (date(2027,1,1),date(2027,1,3)))
        music = [r for r in rows if r['title']=='Music']
        self.assertEqual(music[0]['end'].date(),date(2027,1,2))
        self.assertTrue(music[1]['url'].endswith('?gde=2027-01-08'))

    def test_outlying_venue_requires_verified_cobh_address(self):
        source = item('Music', [['2027-01-01T20:00','2027-01-01T22:00',0]], city='Ballymore')
        with patch.object(events,'safe_get',return_value='<html></html>'), patch.object(events,'extract_event_jsonld',return_value={'locality':'Cobh'}):
            self.assertEqual(len(events._parse_embedded_items([source], today=date(2027,1,1))),1)
        with patch.object(events,'safe_get',return_value='<html></html>'), patch.object(events,'extract_event_jsonld',return_value={'locality':'Cork'}):
            self.assertEqual(events._parse_embedded_items([source], today=date(2027,1,1)),[])

    def test_changed_schema_fails_instead_of_silently_truncating(self):
        with self.assertRaises(RuntimeError):
            events._parse_embedded_items([{'t':'bad'}])
        with self.assertRaises(RuntimeError):
            events._embedded_listing(BeautifulSoup('<script id="incobh-evl-js">var Z=[]</script>', 'html.parser'))


class SafeguardTests(unittest.TestCase):
    def test_count_collapse_is_rejected(self):
        with self.assertRaisesRegex(RuntimeError,'collapsed'):
            hard._assert_not_collapsed('test', hard._events(calendar(1)), calendar(20),ratio=.4)

    def test_independent_refreshes(self):
        with patch.object(hard,'_refresh_cruises') as cruises, patch.object(hard,'_refresh_events',side_effect=RuntimeError('test')):
            self.assertEqual(hard.main(),2); cruises.assert_called_once()
        with patch.object(hard,'_refresh_cruises',side_effect=RuntimeError('test')), patch.object(hard,'_refresh_events') as ev:
            self.assertEqual(hard.main(),2); ev.assert_called_once()
        with patch.object(hard,'_refresh_cruises'), patch.object(hard,'_refresh_events'):
            self.assertEqual(hard.main(),0)
        with patch.object(hard,'_refresh_cruises',side_effect=RuntimeError('test')), patch.object(hard,'_refresh_events',side_effect=RuntimeError('test')):
            self.assertEqual(hard.main(),1)

    def test_event_failure_restores_old_feed(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as temp:
            os.chdir(temp)
            try:
                before = calendar(20).to_ical()
                Path(hard.EVENT_FILE).write_bytes(before)
                with patch.object(hard,'_patch_event_helpers'), patch.object(events,'main',side_effect=lambda: Path(hard.EVENT_FILE).write_bytes(calendar(1).to_ical())):
                    with self.assertRaises(RuntimeError):
                        hard._refresh_events()
                self.assertEqual(Path(hard.EVENT_FILE).read_bytes(),before)
            finally:
                os.chdir(original)

    def test_failed_cruise_generation_restores_both_cruise_feeds(self):
        original = Path.cwd()
        with tempfile.TemporaryDirectory() as temp:
            os.chdir(temp)
            try:
                before = calendar(20).to_ical()
                for path in hard.CRUISE_FILES: Path(path).write_bytes(before)
                def broken():
                    Path(hard.CRUISE_FILES[0]).write_bytes(b'bad')
                    raise RuntimeError('source failed')
                with patch.object(hard,'_patch_cruise_spend_marker'), patch.object(hard.cruises,'main',side_effect=broken):
                    with self.assertRaises(RuntimeError): hard._refresh_cruises()
                for path in hard.CRUISE_FILES: self.assertEqual(Path(path).read_bytes(),before)
            finally:
                os.chdir(original)


if __name__ == '__main__':
    unittest.main()
