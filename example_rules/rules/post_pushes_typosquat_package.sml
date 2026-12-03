Import(
  rules=[
    'models/base.sml',
    'models/post.sml',
  ]
)

# Packages the post tells people to install: pip/uv/poetry/npm/yarn/pnpm commands
# and pypi.org / npmjs.com links, as `pypi:<name>` or `npm:<name>`.
PostPackageInstalls = ExtractPackageInstalls(text=PostText)

PushesTyposquatPackage = Rule(
  when_all=[
    EventType == 'create_post',
    HasTyposquatPackage(packages=PostPackageInstalls),
  ],
  description='Post tells people to install a package that imitates a popular one, e.g. "pip install reqeusts"',
)

WhenRules(
  rules_any=[PushesTyposquatPackage],
  then=[
    LabelAdd(entity=UserId, label='pushed_typosquat_package'),
  ],
)
