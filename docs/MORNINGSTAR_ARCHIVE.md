# Morningstar report archive

`data_bridge_runtime.py` registers `POST /sggg/morningstar-archive`, protected
by the existing Supabase service bearer credential. The dashboard's
`morningstar-send` function validates the user session before calling it.

The destination is fixed to
`\\ehp04\workgroups\James Park\EHP Funds\Morningstar\Portfolio Files`
(the user's `W:` mapping). Client-supplied paths are ignored. Only dated
`morningstar_YYYY-MM-DD.csv` attachments with the 22-column Morningstar template,
matching row dates, UTF-8 encoding and at least one holding are accepted, up
to 4 MB decoded. The reviewed CSV bytes are saved without transformation.

Each archive name contains the report date, UTC save timestamp and unique
suffix. Exclusive creation retains all earlier versions and concurrent saves.
Successful writes are flushed, read back and SHA-256 verified. Write failures
remove the incomplete file and return a failure. The destination must already
exist and be reachable under the signed-in tray runtime's Windows account.

The response includes `status: saved`, `filename`, `path`, `bytes`, `rows` and
`sha256`. The cloud function independently checks the hash/byte count before
emailing; archive-only downloads use the same route and never email.

Validation:
`python -m ruff check data_bridge_runtime.py src/sggg/morningstar_archive.py tests/test_morningstar_archive.py`
then, with `PYTHONPATH=src`, `python -m unittest discover -s tests -p test_morningstar_archive.py`.

Activate through the existing tray-supervised runtime: restart only its verified
`data_bridge_runtime.py` child, leaving ngrok and other workers alone. Verify
health and unauthenticated route rejection, then a signed-in dashboard download
and its exact archived bytes. No email is needed for verification.
