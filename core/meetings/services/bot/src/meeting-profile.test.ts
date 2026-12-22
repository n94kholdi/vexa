import assert from 'node:assert/strict';
import { meetingBrowserArgs } from './capture-bridge.js';
import { withSiteIsolation } from '@vexa/remote-browser';

const guest = meetingBrowserArgs(false);
const signedIn = meetingBrowserArgs(true);
assert(guest.includes('--incognito'));
assert.deepEqual(signedIn, guest.filter(arg => arg !== '--incognito'));
const isolated = withSiteIsolation(signedIn);
assert(!isolated.includes('--incognito'));
assert(isolated.includes('--site-per-process'));
assert(meetingBrowserArgs(false).includes('--incognito'));
console.log('PASS guest, signed-in, site isolation and guest reuse');
