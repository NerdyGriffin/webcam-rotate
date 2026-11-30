# webcam-rotate

Lossless 180° rotation proxy for an MJPEG webcam streamer (ustreamer or mjpg-streamer).

The camera is mounted upside-down and has no flip control, and ustreamer forwards the
camera's MJPEG frames untouched. This service sits between nginx and ustreamer and rotates
every JPEG in the DCT domain with libturbojpeg's `tjTransform`: no decode, no re-encode, no
quality loss.

```
nginx /webcam/ -> 127.0.0.1:8080 webcam-rotate -> 127.0.0.1:8084 ustreamer (crowsnest)
```

## Behaviour

- `/?action=stream`, `/stream`: rotated MJPEG stream. One upstream connection is shared by
  all clients and is closed 5 s after the last client leaves, so the service is idle when
  nobody is watching. Slow clients skip frames instead of lagging.
- `/?action=snapshot`, `/snapshot`: rotated still.
- Everything else (`/state`, static pages) is passed through unchanged.
- A frame that cannot be rotated losslessly (a resolution that is not a multiple of the JPEG
  block size) is dropped and logged. An unrotated frame is never served.

Cost on a Raspberry Pi 5 at 2304x1296: about 16 ms per frame, roughly half a core while a
30 fps stream is being watched.

## Install

```bash
sudo apt-get install -y libturbojpeg0
sudo cp -v webcam-rotate.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now webcam-rotate
```

Then:

1. In `crowsnest.conf`, set the camera's `port: 8084` and restart crowsnest.
2. Set the Moonraker webcam `rotation` to 0 (Mainsail > Settings > Webcams), otherwise
   Mainsail, KlipperScreen, timelapse and Obico rotate a second time.

Python 3 standard library only; the unit and paths assume user `pi` and `~/webcam-rotate`.

## Test

```bash
python3 -m unittest -v
```

The rotation tests need `ffmpeg` to make and decode sample frames.

## Logs

```bash
journalctl -u webcam-rotate -f
```

## Rollback

```bash
sudo systemctl disable --now webcam-rotate
```

Set the crowsnest `port` back to 8080, restart crowsnest, and set the Moonraker webcam
`rotation` back to 180.
