import ModuleAlias from 'module-alias'

ModuleAlias.addAliases({
  '@apps': `${__dirname}/apps`,
  '@config': `${__dirname}/config`,
})
