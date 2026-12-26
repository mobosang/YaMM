"""Per-run video accounting. This is telemetry, never a reason to skip a write check."""
from collections import Counter
from dataclasses import dataclass, field


@dataclass
class RunFiles:
    # The run is bound to a single profile and source scope. IDs survive renames.
    # A path is a fallback only for providers that did not return an ID.
    members: dict[str, int | str] = field(default_factory=dict)
    frozen: set[int] = field(default_factory=set)
    partial: bool = False

    @staticmethod
    def key(file_id, path):
        return f'i:{file_id}' if file_id else 'p:' + path

    def observe(self, entry):
        self.members.setdefault(self.key(entry.id, entry.path), 'pending')

    def skip(self, entry):
        key = self.key(entry.id, entry.path)
        if self.members.get(key) in (None, 'pending'):
            self.members[key] = 'skipped'

    def track(self, row):
        if row.get('state') != 'uncertain':
            self.frozen.discard(row['id'])
        if row['id'] not in self.frozen:
            self.members[self.key(row['file_id'], row['source'])] = row['id']

    def missing(self, entry, job_id):
        key = self.key(entry.id, entry.path)
        if self.members.get(key) == job_id:
            self.members[key] = 'skipped'

    def summary(self, results):
        counts = Counter(results.get(value, 'pending') if isinstance(value, int) else value
                         for value in self.members.values())
        total = len(self.members)
        resolved = counts['done'] + counts['retired'] + counts['skipped']
        review = counts['review'] + counts['uncertain']
        return dict(total=total, done=counts['done'], retired=counts['retired'],
                    skipped=counts['skipped'], review=review, receipts=counts['uncertain'],
                    pending=total - resolved - review, frozen=len(self.frozen), partial=self.partial)

    def snapshot(self):
        return dict(members=self.members, frozen=sorted(self.frozen), partial=self.partial)

    @classmethod
    def restore(cls, data):
        if data is None:
            return cls(partial=True)
        return cls(data['members'], set(data['frozen']), data['partial'])
