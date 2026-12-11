from enum import Enum


# There are more types, currently listing the ones we need to use in code
class EntityType(str, Enum):
    USER = 'User'
    GUILD = 'Guild'
