import neostandard from 'neostandard'

export default [
  ...neostandard({
    ignores: ['node_modules/**', 'coverage/**']
  }),
  {
    rules: {
      'no-unused-vars': ['error', {
        varsIgnorePattern: '^_',
        argsIgnorePattern: '^_',
        caughtErrorsIgnorePattern: '^_'
      }]
    }
  }
]
