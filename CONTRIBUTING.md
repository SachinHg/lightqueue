# Contributing to LightQueue

Thank you for your interest in contributing to LightQueue! This document provides guidelines and information for contributors.

## 🚀 Getting Started

### Prerequisites
- Go 1.21 or later
- Git
- SQLite3 (for testing)

### Development Setup

1. **Fork the repository** on GitHub
2. **Clone your fork**:
   ```bash
   git clone https://github.com/YOUR_USERNAME/lightqueue.git
   cd lightqueue
   ```

3. **Add upstream remote**:
   ```bash
   git remote add upstream https://github.com/aetinerio/lightqueue.git
   ```

4. **Install dependencies**:
   ```bash
   go mod download
   ```

## 🧪 Testing

### Run Tests
```bash
# Run all tests
go test ./...

# Run tests with coverage
go test -cover ./...

# Run specific test
go test -run TestQueue ./...
```

### Test Coverage
We aim for >80% test coverage. Check coverage with:
```bash
go test -coverprofile=coverage.out ./...
go tool cover -html=coverage.out
```

## 📝 Code Style

### Go Standards
- Follow standard Go formatting: `gofmt -s -w .`
- Use `golint` for style checking
- Follow Go naming conventions
- Add comments for exported functions and types

### Code Organization
- Keep functions focused and small
- Use meaningful variable names
- Add error handling for all operations
- Include context in error messages

## 🐛 Bug Reports

### Before Submitting
1. Check existing issues to avoid duplicates
2. Test with the latest version
3. Provide minimal reproduction steps

### Bug Report Template
```markdown
**Describe the bug**
A clear description of what the bug is.

**To Reproduce**
Steps to reproduce the behavior:
1. Go to '...'
2. Click on '....'
3. See error

**Expected behavior**
What you expected to happen.

**Environment:**
- Go version: [e.g. 1.21.0]
- OS: [e.g. macOS, Linux, Windows]
- LightQueue version: [e.g. v1.0.0]

**Additional context**
Add any other context about the problem here.
```

## ✨ Feature Requests

### Before Submitting
1. Check existing feature requests
2. Consider if the feature fits LightQueue's scope
3. Provide use cases and examples

### Feature Request Template
```markdown
**Is your feature request related to a problem?**
A clear description of what the problem is.

**Describe the solution you'd like**
A clear description of what you want to happen.

**Describe alternatives you've considered**
A clear description of any alternative solutions.

**Additional context**
Add any other context or screenshots about the feature request.
```

## 🔧 Pull Requests

### Before Submitting
1. **Create a feature branch**:
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. **Make your changes**:
   - Write tests for new functionality
   - Update documentation if needed
   - Ensure all tests pass

3. **Commit your changes**:
   ```bash
   git add .
   git commit -m "feat: add your feature description"
   ```

4. **Push to your fork**:
   ```bash
   git push origin feature/your-feature-name
   ```

5. **Create a Pull Request** on GitHub

### PR Guidelines
- **Title**: Use conventional commits format (feat:, fix:, docs:, etc.)
- **Description**: Explain what changes you made and why
- **Tests**: Ensure all tests pass
- **Documentation**: Update README or docs if needed
- **Breaking Changes**: Clearly mark any breaking changes

### Commit Message Format
```
type(scope): description

[optional body]

[optional footer]
```

Types:
- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `style`: Code style changes
- `refactor`: Code refactoring
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

## 🏗️ Architecture Guidelines

### Core Principles
- **Simplicity**: Keep the API simple and intuitive
- **Performance**: Optimize for common use cases
- **Reliability**: Ensure message durability and delivery
- **Thread Safety**: All operations must be thread-safe

### Adding New Features
1. **Consider the scope**: Does it fit LightQueue's purpose?
2. **Design the API**: Keep it consistent with existing patterns
3. **Add tests**: Comprehensive test coverage
4. **Update documentation**: README, examples, and API docs
5. **Performance impact**: Consider memory and CPU usage

## 📊 Performance Considerations

### Benchmarks
When adding performance-critical features:
1. Add benchmarks to measure impact
2. Run existing benchmarks to ensure no regression
3. Document performance characteristics

```bash
# Run benchmarks
go test -bench=. ./...

# Compare benchmarks
go test -bench=. -benchmem ./... > new.txt
benchcmp old.txt new.txt
```

### Memory Usage
- Be mindful of memory allocations
- Use object pooling where appropriate
- Monitor heap usage in tests

## 🔍 Code Review Process

### For Contributors
1. **Self-review**: Check your own code before submitting
2. **Address feedback**: Respond to review comments promptly
3. **Be patient**: Reviews may take time, especially for large changes

### For Maintainers
1. **Be constructive**: Provide helpful feedback
2. **Test changes**: Verify functionality works as expected
3. **Merge promptly**: Don't let PRs sit for too long

## 📚 Documentation

### Types of Documentation
- **README.md**: Getting started and basic usage
- **API Documentation**: Function and type documentation
- **Examples**: Real-world usage examples
- **Performance Guide**: Optimization tips and benchmarks

### Writing Documentation
- Use clear, concise language
- Include code examples
- Explain the "why" not just the "what"
- Keep examples simple and focused

## 🎯 Roadmap

### Current Focus Areas
- Performance optimizations
- Additional storage backends
- Enhanced monitoring capabilities
- Better error handling and recovery

### Future Considerations
- Distributed queue support
- Web dashboard for monitoring
- Additional language bindings
- Cloud-native features

## 💬 Community

### Getting Help
- **GitHub Issues**: For bugs and feature requests
- **Discussions**: For questions and general discussion
- **Code Review**: Learn from others' contributions

### Code of Conduct
- Be respectful and inclusive
- Focus on constructive feedback
- Help others learn and grow
- Follow the Golden Rule

## 🏆 Recognition

Contributors will be recognized in:
- CONTRIBUTORS.md file
- Release notes for significant contributions
- GitHub contributor graphs

Thank you for contributing to LightQueue! 🚀
