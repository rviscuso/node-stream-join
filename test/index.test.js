/**
 * Created by rviscuso on 7/12/17.
 */

require('chai').should();
const _ = require('highland');
const PassThrough = require('stream').PassThrough;

const join = require('../index');

const a1 = [
    { name: 'Cosmo', ss: 12345 },
    { name: 'Kramer', ss: 12345 },
    { name: 'Kramer', ss: 11111 },
    { name: 'Elaine', ss: 23456 },
    { name: 'George', ss: 34567 },
    { name: 'Newman', ss: 45678 },
    { name: 'Jerry', ss: 56789 },
];

const a2 = [
    { ssn: 12345, name: 'Kramer', score: 500 },
    { ssn: 23456, name: 'Elaine', score: 600 },
    { ssn: 34567, name: 'George', score: 700 },
    { ssn: 45678, name: 'Newman', score: 800 },
    { ssn: 56789, name: 'Jerry', score: 750 },
    { ssn: 99999, name: 'Frank', score: 750 },
];

const a3 = [
    { social: 12345, dl: 11111 },
    { social: 23456, dl: 22222 },
    { social: 34567, dl: 33333 },
    { social: 45678, dl: 44444 },
    { social: 56789, dl: 55555 },
];

let s1, s2, s3;

describe('readme', function () {

    it('concatenates two streams', function () {
        const s1 = new PassThrough({ objectMode: true });
        const s2 = new PassThrough({ objectMode: true });

        const joined = join([s1, s2]);

        s1.push({ value: 1 });
        s2.push({ value: 'a' });
        s1.push({ value: 2 });
        s1.push(null);
        s2.push({ value: 'b' });
        s2.push(null);

        return _(joined)
            .collect()
            .toPromise(Promise)
            .then(x => x.should.eql([
                { value: 1 },
                { value: 'a' },
                { value: 2 },
                { value: 'b' },
            ]));
    })

    it('joins on single field', function () {
        const firstNames = new PassThrough({ objectMode: true });
        const lastNames = new PassThrough({ objectMode: true });

        const joined = join([firstNames, lastNames], 'id');

        firstNames.push({ firstName: 'Cosmo', id: 1 });
        firstNames.push({ firstName: 'Elaine', id: 2 });
        firstNames.push({ firstName: 'George', id: 3 });
        firstNames.push({ firstName: 'Jerry', id: 4 });

        lastNames.push({ lastName: 'Benes', id: 2 });
        lastNames.push({ lastName: 'Seinfeld', id: 4 });
        lastNames.push({ lastName: 'Kramer', id: 1 });
        lastNames.push({ lastName: 'Costanza', id: 3 });

        firstNames.push(null);
        lastNames.push(null);

        return _(joined)
            .collect()
            .toPromise(Promise)
            .then(x => x.should.have.deep.members([
                { firstName: 'Cosmo', id: 1, lastName: 'Kramer' },
                { firstName: 'Elaine', id: 2, lastName: 'Benes' },
                { firstName: 'George', id: 3, lastName: 'Costanza' },
                { firstName: 'Jerry', id: 4, lastName: 'Seinfeld' },
            ]))
    })

    it('joins on different fields', function () {
        const firstNames = new PassThrough({ objectMode: true });
        const lastNames = new PassThrough({ objectMode: true });

        const joined = join([firstNames, lastNames], [['id', 'pid']]);

        firstNames.push({ firstName: 'Cosmo', id: 1 });
        firstNames.push({ firstName: 'Elaine', id: 2 });
        firstNames.push({ firstName: 'George', id: 3 });
        firstNames.push({ firstName: 'Jerry', id: 4 });

        lastNames.push({ lastName: 'Benes', pid: 2 });
        lastNames.push({ lastName: 'Seinfeld', pid: 4 });
        lastNames.push({ lastName: 'Kramer', pid: 1 });
        lastNames.push({ lastName: 'Costanza', pid: 3 });

        firstNames.push(null);
        lastNames.push(null);

        return _(joined)
            .collect()
            .toPromise(Promise)
            .then(x => x.should.have.deep.members([
                { firstName: 'Cosmo', id: 1, lastName: 'Kramer', pid: 1 },
                { firstName: 'Elaine', id: 2, lastName: 'Benes', pid: 2 },
                { firstName: 'George', id: 3, lastName: 'Costanza', pid: 3 },
                { firstName: 'Jerry', id: 4, lastName: 'Seinfeld', pid: 4 },
            ]))
    })

    it('joins on composite fields', function () {
        const firstNames = new PassThrough({ objectMode: true });
        const lastNames = new PassThrough({ objectMode: true });

        const joined = join(
            [firstNames, lastNames],
            [['firstName', 'fname'], ['lastName', 'lname']]
        )

        firstNames.push({ firstName: 'Cosmo', lastName: 'Kramer', id: 1 });
        firstNames.push({ firstName: 'Elaine', lastName: 'Benes', id: 2 });
        firstNames.push({ firstName: 'George', lastName: 'Costanza', id: 3 });
        firstNames.push({ firstName: 'Jerry', lastName: 'Seinfeld', id: 4 });

        lastNames.push({ fname: 'Elaine', lname: 'Benes', pid: 2 });
        lastNames.push({ fname: 'Jerry', lname: 'Seinfeld', pid: 4 });
        lastNames.push({ fname: 'Cosmo', lname: 'Kramer', pid: 1 });
        lastNames.push({ fname: 'George', lname: 'Costanza', pid: 3 });

        firstNames.push(null);
        lastNames.push(null);

        return _(joined)
            .collect()
            .toPromise(Promise)
            .then(x => x.should.have.deep.members([
                { firstName: 'Cosmo', lastName: 'Kramer', id: 1, fname: 'Cosmo', lname: 'Kramer', pid: 1 },
                { firstName: 'Elaine', lastName: 'Benes', id: 2, fname: 'Elaine', lname: 'Benes', pid: 2 },
                { firstName: 'George', lastName: 'Costanza', id: 3, fname: 'George', lname: 'Costanza', pid: 3 },
                { firstName: 'Jerry', lastName: 'Seinfeld', id: 4, fname: 'Jerry', lname: 'Seinfeld', pid: 4 },
            ]))
    })
})

describe('join', function () {

    beforeEach(function () {
        s1 = _(a1);
        s2 = _(a2);
        s3 = _(a3);
    });
    it('join on single field name, no squash', function () {
        return _(join([s1, s2], 'name'))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(6);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Kramer', 'Elaine', 'George', 'Newman', 'Jerry'].sort());
            });
    });

    it('join on single field name in array, no squash', function () {
        return _(join([s1, s2], ['name']))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(6);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Kramer', 'Elaine', 'George', 'Newman', 'Jerry'].sort());
            });
    });

    it('join on same field name, no squash', function () {
        return _(join([s1, s2], [['name', 'name']]))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(6);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Kramer', 'Elaine', 'George', 'Newman', 'Jerry'].sort());
            });
    });

    it('join on same field name, yes squash', function () {
        return _(join([{ stream: s1, squash: true }, { stream: s2 }], [['name', 'name']]))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(5);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Elaine', 'George', 'Newman', 'Jerry'].sort());
            });
    });

    it('keeps whole rows together when squashing matches under an alias', async function () {
        const sellers = _([{ seller: 'A' }, { seller: 'B' }, { seller: 'C' }]);
        const orders = _([
            { seller: 'A', order: 1, amount: 10 },
            { seller: 'A', order: 2, amount: 10 },
            { seller: 'A', order: 3, amount: 20 },
            { seller: 'B', order: 4, amount: 0 },
        ]);
        const result = await _(join([
            { stream: sellers },
            { stream: orders, alias: 'orders', squash: true, nullable: true, omitJoinField: true },
        ], 'seller')).collect().toPromise(Promise);

        result.should.have.deep.members([
            { seller: 'A', orders: [{ order: 1, amount: 10 }, { order: 2, amount: 10 }, { order: 3, amount: 20 }] },
            { seller: 'B', orders: [{ order: 4, amount: 0 }] },
            { seller: 'C' },
        ]);
    });

    it('retains join fields by default for each squashed alias', async function () {
        const left = [{ id: 1, a: 'x' }, { id: 1, a: 'y' }];
        const right = [{ id: 1, b: 'z' }, { id: 1, b: 'z' }];
        const result = await _(join([
            { stream: _(left), alias: 'L', squash: true },
            { stream: _(right), alias: 'R', squash: true },
        ], 'id')).collect().toPromise(Promise);

        result.should.eql([{ L: left, R: right }]);
    });

    it('join on different field names', async function () {
        return _(join([s1, s2, s3], [['ss', 'ssn', 'social']]))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(6);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Kramer', 'Elaine', 'George', 'Newman', 'Jerry'].sort());
            });
    });

    it('join on 2 different fields', async function () {
        return _(join([s1, s2], [['ss', 'ssn'], ['name', 'name']]))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(5);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Elaine', 'George', 'Newman', 'Jerry'].sort());
            });
    });

    it('join streams with nullable true', async function () {
        return _(join(
            [{ stream: s1, nullable: true, includeJoinField: true }, { stream: s2, nullable: true }],
            [['ss', 'ssn']])
        )
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(8);
                r.map(x => x.name).sort().should.eql(['Kramer', 'Kramer', 'Kramer', 'Elaine', 'George', 'Newman', 'Jerry', 'Frank'].sort());
                // Note Cosmo gets overwritten by Kramer since they have the same SSN, so this is correct
            });
    });

    it('join streams with aliases', async function () {
        return _(join(
            [{ stream: s1, alias: 'ssnData' }, { stream: s2, alias: 'creditData' }],
            [['ss', 'ssn']])
        )
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(6);
                r.forEach(x => x.should.include.keys(['ssnData', 'creditData']));
            });
    })

});

describe('edge cases', function () {

    it('forwards errors from an input stream when joining', function (done) {
        const s1 = new PassThrough({ objectMode: true });
        const s2 = new PassThrough({ objectMode: true });

        join([s1, s2], 'id').on('error', err => {
            err.message.should.equal('boom');
            done();
        });

        s1.emit('error', new Error('boom'));
    });

    it('joins on falsy keys like 0 and empty string', function () {
        const left = _([{ id: 0, a: 'zero' }, { id: '', a: 'empty' }, { id: 1, a: 'one' }]);
        const right = _([{ id: 0, b: 'ZERO' }, { id: '', b: 'EMPTY' }, { id: 1, b: 'ONE' }]);

        return _(join([left, right], 'id'))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(3);
                r.map(x => x.a + x.b).sort().should.eql(['emptyEMPTY', 'oneONE', 'zeroZERO']);
            });
    });

    it('does not pollute Object.prototype with a __proto__ join key', function () {
        const left = _([{ id: '__proto__', a: 1 }]);
        const right = _([{ id: '__proto__', b: 2 }]);

        return _(join([left, right], 'id'))
            .collect()
            .toPromise(Promise)
            .then(r => {
                const polluted = Object.prototype.hasOwnProperty.call(Object.prototype, 0);
                // Undo pollution before asserting, so a failure here can't break other tests
                delete Object.prototype[0];
                delete Object.prototype[1];
                polluted.should.equal(false);
                r.should.eql([{ id: '__proto__', a: 1, b: 2 }]);
            });
    });

    it('does not match composite keys whose values contain commas', function () {
        const left = _([{ f1: 'a,b', f2: 'c', side: 'L' }, { f1: 'x', f2: 'y', side: 'L' }]);
        const right = _([{ f1: 'a', f2: 'b,c', other: 'R1' }, { f1: 'x', f2: 'y', other: 'R2' }]);

        return _(join([left, right], ['f1', 'f2']))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.should.eql([{ f1: 'x', f2: 'y', side: 'L', other: 'R2' }]);
            });
    });

    it('keeps an unmatched row under its own stream alias', function () {
        const left = _([{ id: 1, a: 'x' }]);
        const right = _([{ id: 2, b: 'y' }]);

        return _(join(
            [{ stream: left, alias: 'L', nullable: true }, { stream: right, alias: 'R', nullable: true }],
            'id'
        ))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.should.have.deep.members([
                    { L: { id: 1, a: 'x' } },
                    { R: { id: 2, b: 'y' } },
                ]);
            });
    });

    it('emits rows with a null join key when the other streams are nullable', function () {
        const left = _([{ id: 1, a: 'x' }, { id: null, a: 'n' }, { a: 'u' }]);
        const right = _([{ id: 1, b: 'y' }, { b: 'z' }]);

        // right is nullable, left is not: left's null-key rows are kept (left outer join),
        // right's null-key row is dropped
        return _(join([{ stream: left }, { stream: right, nullable: true }], 'id'))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.should.have.deep.members([
                    { id: 1, a: 'x', b: 'y' },
                    { id: null, a: 'n' },
                    { a: 'u' },
                ]);
            });
    });

});
describe('early emit', function () {

    it('emits a match before the input streams end', function (done) {
        const left = new PassThrough({ objectMode: true });
        const right = new PassThrough({ objectMode: true });

        join([left, right], 'id').once('data', row => {
            row.should.eql({ id: 1, a: 'x', b: 'y' });
            done();
        });

        // Neither stream ends: the joined row must arrive anyway
        left.push({ id: 1, a: 'x' });
        right.push({ id: 1, b: 'y' });
    });

    it('emits each combination once when later rows join an emitted group', function () {
        const left = new PassThrough({ objectMode: true });
        const right = new PassThrough({ objectMode: true });

        const joined = join([left, right], 'id');

        left.push({ id: 1, a: 1 });
        right.push({ id: 1, b: 1 });
        left.push({ id: 1, a: 2 });
        right.push({ id: 1, b: 2 });
        left.push(null);
        right.push(null);

        return _(joined)
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.length.should.equal(4);
                r.should.have.deep.members([
                    { id: 1, a: 1, b: 1 },
                    { id: 1, a: 1, b: 2 },
                    { id: 1, a: 2, b: 1 },
                    { id: 1, a: 2, b: 2 },
                ]);
            });
    });

});

describe('join fields', function () {

    it('ignores inherited properties as join values', function () {
        const left = _([{ a: 1 }]);
        const right = _([{ b: 2 }]);

        // 'constructor' is inherited from Object.prototype, not a field of these rows
        return _(join([left, right], 'constructor'))
            .collect()
            .toPromise(Promise)
            .then(r => r.should.eql([]));
    });

    it('joins on nested field paths', function () {
        const left = _([{ user: { id: 1 }, a: 'x' }, { user: { id: 2 }, a: 'z' }]);
        const right = _([{ owner: { id: 1 }, b: 'y' }, { owner: {}, b: 'w' }]);

        return _(join([left, right], [['user.id', 'owner.id']]))
            .collect()
            .toPromise(Promise)
            .then(r => r.should.eql([{ user: { id: 1 }, a: 'x', owner: { id: 1 }, b: 'y' }]));
    });

    it('joins on array index paths', function () {
        const left = _([{ items: [{ sku: 'A1' }], a: 'x' }]);
        const right = _([{ sku: 'A1', b: 'y' }]);

        return _(join([left, right], [['items[0].sku', 'sku']]))
            .collect()
            .toPromise(Promise)
            .then(r => r.should.eql([{ items: [{ sku: 'A1' }], a: 'x', sku: 'A1', b: 'y' }]));
    });

    it('prefers a key containing a dot over a path', function () {
        const left = _([{ 'a.b': 1, a: { b: 2 }, side: 'L' }]);
        const right = _([{ 'a.b': 1, other: 'R' }]);

        return _(join([left, right], 'a.b'))
            .collect()
            .toPromise(Promise)
            .then(r => r.should.eql([{ 'a.b': 1, a: { b: 2 }, side: 'L', other: 'R' }]));
    });

    it('omits a nested join field without changing the input row', function () {
        const rightRow = { owner: { id: 1, name: 'n' }, b: 'y' };
        const left = _([{ id: 1, a: 'x' }]);
        const right = _([rightRow]);

        return _(join([{ stream: left }, { stream: right, omitJoinField: true }], [['id', 'owner.id']]))
            .collect()
            .toPromise(Promise)
            .then(r => {
                r.should.eql([{ id: 1, a: 'x', owner: { name: 'n' }, b: 'y' }]);
                rightRow.should.eql({ owner: { id: 1, name: 'n' }, b: 'y' });
            });
    });

});
