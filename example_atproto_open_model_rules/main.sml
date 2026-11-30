Import(
  rules=[
    'models/base.sml',
    'models/post.sml',
  ],
)

Require(
  rule='rules/scratch_policies.sml',
  require_if=(IsCreate or IsUpdate) and Collection == 'app.bsky.feed.post' and HasText,
)

Require(
  rule='rules/image_policies.sml',
  require_if=(IsCreate or IsUpdate) and Collection == 'app.bsky.feed.post' and HasImage,
)
