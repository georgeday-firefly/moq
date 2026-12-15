//! Live native pictures, independent of the playback queue.
use crate::feed::{Feed, Picture};
use std::sync::Arc;
use tokio::sync::{broadcast::error::RecvError, watch};

pub(crate) type Publisher = watch::Sender<Option<Feed>>;

/// A passive handle that follows the transcoder's selected video track.
#[derive(Clone)]
pub struct FrameSource(pub(crate) watch::Receiver<Option<Feed>>);

/// One subscription. Drop it to release its demand, even during a source change.
pub struct Frames {
	latest: watch::Receiver<Option<(u64, Picture)>>,
	last: u64,
}

/// One native-size decoded picture shared with any active encoders.
pub struct Sample {
	/// Source group start in track units.
	pub group: u64,
	/// Original surface and presentation timestamp. Release promptly after use.
	pub frame: Arc<moq_video::Frame>,
	/// Pictures passed over by this reader since its preceding sample.
	pub skipped: u64,
}

impl FrameSource {
	/// Start reading on the current Tokio runtime. Each reader keeps just the
	/// latest picture and follows source replacements even when it stops polling.
	pub fn subscribe(&self) -> Frames {
		let (tx, latest) = watch::channel(None);
		let mut source = self.0.clone();
		tokio::spawn(async move {
			let mut sequence = 0;
			loop {
				if source.has_changed().is_err() {
					return;
				}
				let feed = source.borrow_and_update().clone();
				let Some(feed) = feed else {
					tokio::select! {
						_ = tx.closed() => return,
						_ = source.changed() => continue,
					}
				};
				let mut listener = feed.latest();
				loop {
					tokio::select! {
						biased;
						_ = tx.closed() => return,
						_ = source.changed() => {
							tx.send_replace(None);
							break;
						}
						item = listener.receiver.recv() => match item {
							Ok(picture) => {
								sequence += 1;
								tx.send_replace(Some((sequence, picture)));
							}
							Err(RecvError::Lagged(n)) => sequence += n,
							Err(RecvError::Closed) => return,
						},
					}
				}
			}
		});
		Frames { latest, last: 0 }
	}
}

impl Frames {
	/// The newest unread picture, or None when this decode session ends.
	pub async fn recv(&mut self) -> Option<Sample> {
		loop {
			self.latest.changed().await.ok()?;
			if let Some((sequence, picture)) = self.latest.borrow_and_update().clone() {
				let skipped = sequence - self.last - 1;
				self.last = sequence;
				return Some(Sample {
					frame: picture.frame,
					group: picture.group,
					skipped,
				});
			}
		}
	}
}
